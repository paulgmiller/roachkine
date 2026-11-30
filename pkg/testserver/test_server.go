package testserver

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/url"
	"os"

	"sync"
	"testing"
	"time"

	"github.com/paulgmiller/roachkine/pkg/app"

	"github.com/paulgmiller/roachkine/pkg/endpoint"
	"github.com/sirupsen/logrus"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/kubernetes"
	"go.etcd.io/etcd/server/v3/embed"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest"
	"google.golang.org/grpc"
	storagetesting "k8s.io/apiserver/pkg/storage/testing"
)

// This is a drop-in replacement for the embedded etcd test server at:
// https://github.com/kubernetes/kubernetes/blob/v1.34.1/staging/src/k8s.io/apiserver/pkg/storage/etcd3/testserver/test_server.go

func NewTestConfig(t testing.TB) *embed.Config {
	cfg := embed.NewConfig()

	cfg.Dir = t.TempDir()
	cfg.ListenClientUrls = []url.URL{{Scheme: "unix", Path: cfg.Dir + "/kine.sock"}}
	cfg.WatchProgressNotifyInterval = 5 * time.Second
	os.Chmod(cfg.Dir, 0700)
	return cfg
}

func RunEtcd(t testing.TB, cfg *embed.Config) *kubernetes.Client {
	t.Helper()
	logrus.SetLevel(logrus.TraceLevel)
	logrus.SetFormatter(&logrus.TextFormatter{
		FullTimestamp:   true,
		TimestampFormat: time.RFC3339Nano,
	})
	logrus.SetOutput(t.Output())

	if cfg == nil {
		cfg = NewTestConfig(t)
	}

	ctx, cancel := context.WithCancel(t.Context())
	wg := &sync.WaitGroup{}
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})

	config := app.Config(nil)
	config.WaitGroup = wg
	config.Listener = cfg.ListenClientUrls[0].String()
	config.NotifyInterval = cfg.WatchProgressNotifyInterval

	// use a unique database for each test
	u, err := url.Parse(config.Endpoint)
	if err != nil || u.Scheme != "cockroach" {
		t.Fatal("set KINE_ENDPOINT to the test cockroach:// URL")
	}
	u.Path += fmt.Sprintf("%.8x", sha256.Sum256([]byte(cfg.Dir)))
	config.Endpoint = u.String()
	e, err := endpoint.Listen(ctx, config)
	if err != nil {
		t.Fatal(err)
	}

	tlsConfig, err := e.TLSConfig.ClientConfig()
	if err != nil {
		t.Fatal(err)
	}

	// We don't have a ready channel, so just sleep for a bit
	time.Sleep(time.Second)

	clientConfig := clientv3.Config{
		TLS:         tlsConfig,
		Endpoints:   e.Endpoints,
		DialTimeout: 10 * time.Second,
		DialOptions: []grpc.DialOption{grpc.WithBlock()},
		Logger:      zaptest.NewLogger(t, zaptest.Level(zapcore.ErrorLevel)).Named("etcd-client"),
	}
	if os.Getenv("ROACHKINE_SPLIT_TEST") == "true" {
		config.Listener = "unix://" + cfg.Dir + "/reader.sock"
		reader, err := endpoint.Listen(ctx, config)
		if err != nil {
			t.Fatal(err)
		}
		readConfig := clientConfig
		readConfig.Endpoints = reader.Endpoints
		readClient, err := clientv3.New(readConfig)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { readClient.Close() })
		clientConfig.DialOptions = append(clientConfig.DialOptions,
			grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				if method == "/etcdserverpb.KV/Range" {
					cc = readClient.ActiveConnection()
				}
				return invoke(ctx, method, req, reply, cc, opts...)
			}),
			grpc.WithChainStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, stream grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
				return stream(ctx, desc, readClient.ActiveConnection(), method, opts...)
			}))
	}
	client, err := kubernetes.New(clientConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	kubernetesRecorder := storagetesting.NewKubernetesRecorder(client.Kubernetes)
	client.KV = storagetesting.NewKVRecorder(client.KV, kubernetesRecorder)
	client.Kubernetes = kubernetesRecorder
	return client
}
