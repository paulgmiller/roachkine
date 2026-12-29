package endpoint

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/paulgmiller/roachkine/pkg/cockroach"
	"github.com/paulgmiller/roachkine/pkg/unified"

	"github.com/paulgmiller/roachkine/pkg/server"
	"github.com/paulgmiller/roachkine/pkg/tls"
	"github.com/paulgmiller/roachkine/pkg/util"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/server/v3/embed"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/peer"
)

const (
	KineSocket          = "unix://kine.sock"
	GracefulStopTimeout = 2 * time.Second

	grpcOverheadBytes = 512 * 1024
	maxSendBytes      = math.MaxInt32
)

type Config struct {
	GRPCServer           *grpc.Server
	WaitGroup            *sync.WaitGroup
	Listener             string
	Endpoint             string
	ConnectionPoolConfig cockroach.PoolConfig
	ServerTLSConfig      tls.Config
	BackendTLSConfig     tls.Config
	MetricsRegisterer    prometheus.Registerer
	NotifyInterval       time.Duration
	EmulatedETCDVersion  string
	LogFormat            string
}

type ETCDConfig struct {
	Endpoints []string
	TLSConfig tls.Config
}

func Listen(ctx context.Context, config Config) (etcd ETCDConfig, rerr error) {
	wg := getOrCreateWaitGroup(config)
	bctx, bcancel := context.WithCancel(ctx)
	defer func() {
		if rerr != nil {
			bcancel()
		}
	}()

	backend, err := unified.New(bctx, wg, &cockroach.Config{
		MetricsRegisterer:    config.MetricsRegisterer,
		Endpoint:             config.Endpoint,
		BackendTLSConfig:     config.BackendTLSConfig,
		ConnectionPoolConfig: config.ConnectionPoolConfig,
	})

	if err != nil {
		return ETCDConfig{}, fmt.Errorf("open CockroachDB: %w", err)
	}
	grpcServer, err := getOrCreateGRPCServer(config)
	if err != nil {
		return ETCDConfig{}, fmt.Errorf("creating GRPC server: %w", err)
	}

	if err := backend.Start(bctx); err != nil {
		return ETCDConfig{}, fmt.Errorf("starting kine backend: %w", err)
	}

	// set up GRPC server and register services
	b := server.New(backend, endpointScheme(config), config.NotifyInterval, config.EmulatedETCDVersion)
	b.Register(grpcServer)

	// Open the configured Unix or TCP listener.
	listener, err := createListener(bctx, config)
	if err != nil {
		return ETCDConfig{}, fmt.Errorf("creating listener: %w", err)
	}

	wg.Go(func() {
		<-bctx.Done()
		timer := time.AfterFunc(GracefulStopTimeout, grpcServer.Stop)
		defer timer.Stop()
		grpcServer.GracefulStop()
	})
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := grpcServer.Serve(listener); err != nil && !errors.Is(err, context.Canceled) {
			logrus.Errorf("RoachKine gRPC server exited: %v", err)
		}
	}()

	endpoint := endpointURL(config, listener)
	logrus.Infof("RoachKine available at %s", endpoint)

	return ETCDConfig{
		Endpoints: []string{endpoint},
		TLSConfig: tls.Config{
			CAFile: config.ServerTLSConfig.CAFile,
		},
	}, nil
}

// endpointURL returns a URI string suitable for use as a local etcd endpoint.
// For TCP sockets, it is assumed that the port can be reached via the loopback address.
func endpointURL(config Config, listener net.Listener) string {
	scheme := endpointScheme(config)
	address := listener.Addr().String()
	if !strings.HasPrefix(scheme, "unix") {
		_, port, err := net.SplitHostPort(address)
		if err != nil {
			logrus.Warnf("failed to get listener port: %v", err)
			port = "2379"
		}
		address = "127.0.0.1:" + port
	}

	return scheme + "://" + address
}

// endpointScheme returns the URI scheme for the listener specified by the configuration.
func endpointScheme(config Config) string {
	if config.Listener == "" {
		config.Listener = KineSocket
	}

	scheme, _ := util.SchemeAndAddress(config.Listener)
	if scheme != "unix" {
		scheme = "http"
	}

	if config.ServerTLSConfig.CertFile != "" && config.ServerTLSConfig.KeyFile != "" {
		// yes, etcd supports the "unixs" scheme for TLS over unix sockets
		scheme += "s"
	}

	return scheme
}

// createListener returns a listener bound to the requested protocol and address.
func createListener(ctx context.Context, config Config) (ret net.Listener, rerr error) {
	if config.Listener == "" {
		config.Listener = KineSocket
	}
	scheme, address := util.SchemeAndAddress(config.Listener)

	if scheme == "unix" {
		if err := os.Remove(address); err != nil && !os.IsNotExist(err) {
			logrus.Warnf("failed to remove socket %s: %v", address, err)
		}
		defer func() {
			if err := os.Chmod(address, 0600); err != nil {
				rerr = err
			}
		}()
	} else {
		scheme = "tcp"
	}

	lc := net.ListenConfig{}
	return lc.Listen(ctx, scheme, address)
}

// getOrCreateWaitGroup returns either the provided WaitGroup, or creates a new one
func getOrCreateWaitGroup(config Config) *sync.WaitGroup {
	if config.WaitGroup != nil {
		return config.WaitGroup
	}
	return &sync.WaitGroup{}
}

// getOrCreateGRPCServer returns either a preconfigured GRPC server, or builds a new GRPC
// server using upstream keepalive defaults plus the local Server TLS configuration.
func getOrCreateGRPCServer(config Config) (*grpc.Server, error) {
	if config.GRPCServer != nil {
		return config.GRPCServer, nil
	}

	gopts := []grpc.ServerOption{
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             embed.DefaultGRPCKeepAliveMinTime,
			PermitWithoutStream: false,
		}),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:    embed.DefaultGRPCKeepAliveInterval,
			Timeout: embed.DefaultGRPCKeepAliveTimeout,
		}),
		grpc.MaxConcurrentStreams(embed.DefaultMaxConcurrentStreams),
		grpc.MaxRecvMsgSize(int(embed.DefaultMaxRequestBytes) + grpcOverheadBytes),
		grpc.MaxSendMsgSize(maxSendBytes),
	}

	if logrus.IsLevelEnabled(logrus.TraceLevel) {
		gopts = append(gopts,
			grpc.UnaryInterceptor(unaryStatsInterceptor),
			grpc.StreamInterceptor(streamStatsInterceptor),
		)
	}

	if config.ServerTLSConfig.CertFile != "" && config.ServerTLSConfig.KeyFile != "" {
		tlsConfig, err := config.ServerTLSConfig.ServerConfig()
		if err != nil {
			return nil, err
		}
		creds := credentials.NewTLS(tlsConfig)
		gopts = append(gopts, grpc.Creds(creds))
	}

	return grpc.NewServer(gopts...), nil
}

func unaryStatsInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
	start := time.Now()
	clientAddr := ""
	if client, ok := peer.FromContext(ctx); ok {
		clientAddr = client.Addr.String()
		if host, _, err := net.SplitHostPort(clientAddr); err == nil {
			clientAddr = host
		}
	}
	defer func() {
		logrus.Tracef("UNARY STATS client=%s, method=%s, time=%s", clientAddr, info.FullMethod, time.Since(start).Truncate(time.Microsecond))
	}()
	return handler(ctx, req)
}

func streamStatsInterceptor(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	clientAddr := ""
	if client, ok := peer.FromContext(ss.Context()); ok {
		clientAddr = client.Addr.String()
		if host, _, err := net.SplitHostPort(clientAddr); err == nil {
			clientAddr = host
		}
	}
	return handler(srv, &loggingServerStream{ServerStream: ss, clientAddr: clientAddr})
}

type loggingServerStream struct {
	grpc.ServerStream
	clientAddr string
}

func (l *loggingServerStream) SendMsg(m any) error {
	start := time.Now()
	defer func() {
		if wr, ok := m.(*etcdserverpb.WatchResponse); ok {
			logrus.Tracef("STREAM STATS WATCH SEND DONE client=%s, id=%d, revision=%d, events=%d, size=%d, created=%v, canceled=%v, reason=%q, time=%s",
				l.clientAddr, wr.WatchId, wr.Header.Revision, len(wr.Events), proto.Size(wr), wr.Created, wr.Canceled, wr.CancelReason, time.Since(start).Truncate(time.Microsecond))
			return
		}
		if rsr, ok := m.(*etcdserverpb.RangeStreamResponse); ok {
			logrus.Tracef("STREAM STATS SENDMSG client=%s, name=%s, size=%d, time=%s, kvs=%d, count=%d, more=%t, header=%s",
				l.clientAddr, proto.MessageName(rsr), proto.Size(rsr), time.Since(start).Truncate(time.Microsecond), len(rsr.RangeResponse.Kvs), rsr.RangeResponse.Count, rsr.RangeResponse.More, rsr.RangeResponse.Header)
			return
		}
		if p, ok := m.(proto.Message); ok {
			logrus.Tracef("STREAM STATS SENDMSG client=%s, name=%s, size=%d, time=%s", l.clientAddr, proto.MessageName(p), proto.Size(p), time.Since(start).Truncate(time.Microsecond))
		}
	}()
	return l.ServerStream.SendMsg(m)
}

func (l *loggingServerStream) RecvMsg(m any) error {
	return l.ServerStream.RecvMsg(m)
}
