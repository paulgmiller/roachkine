package endpoint_test

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/paulgmiller/roachkine/pkg/endpoint"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// Use the original native binary to create the database through its public API.
func TestReopenOriginalNativeDatabase(t *testing.T) {
	old, dsn := os.Getenv("KINE_ORIGINAL_BINARY"), os.Getenv("KINE_COCKROACH_TEST_DSN")
	if old == "" || dsn == "" {
		t.Skip("set KINE_ORIGINAL_BINARY and KINE_COCKROACH_TEST_DSN")
	}
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	u.Scheme = "postgres"
	admin, err := pgx.Connect(t.Context(), u.String())
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("reopen_%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_, err := admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize()+" CASCADE")
		if err != nil {
			t.Error(err)
		}
		admin.Close(context.Background())
	})
	u.Scheme = "cockroach"
	u.Path = "/" + name
	socket := "unix://" + filepath.Join(t.TempDir(), "old.sock")
	oldCtx, stop := context.WithCancel(t.Context())
	cmd := exec.CommandContext(oldCtx, old, "--endpoint", u.String(), "--listen-address", socket, "--metrics-bind-address", "0")
	if err := cmd.Start(); err != nil {
		stop()
		t.Fatal(err)
	}
	var shutdown sync.Once
	closeOld := func() { shutdown.Do(func() { stop(); _ = cmd.Wait() }) }
	defer closeOld()
	client := func(addr string) *clientv3.Client {
		c, err := clientv3.New(clientv3.Config{Endpoints: []string{addr}, DialTimeout: 5 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	const key = "/registry/configmaps/default/old"
	first, err := client(socket).Put(ctx, key, "original")
	if err != nil {
		t.Fatal(err)
	}
	closeOld()
	srvCtx, stopNew := context.WithCancel(ctx)
	wg := new(sync.WaitGroup)
	defer func() { stopNew(); wg.Wait() }()
	e, err := endpoint.Listen(srvCtx, endpoint.Config{Endpoint: u.String(), Listener: "tcp://127.0.0.1:0", WaitGroup: wg, NotifyInterval: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	c := client(e.Endpoints[0])
	got, err := c.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Kvs) != 1 || string(got.Kvs[0].Value) != "original" || got.Kvs[0].ModRevision != first.Header.Revision {
		t.Fatalf("unexpected reopened data %v", got)
	}
	next, err := c.Put(ctx, key, "new")
	if err != nil {
		t.Fatal(err)
	}
	if next.Header.Revision != first.Header.Revision+1 {
		t.Fatalf("revision advanced from %d to %d", first.Header.Revision, next.Header.Revision)
	}
}

func TestRequireCockroachEndpoint(t *testing.T) {
	for _, dsn := range []string{"", "cockroach://", "postgres://user:secret@db/test", "sqlite://state.db"} {
		_, err := endpoint.Listen(t.Context(), endpoint.Config{Endpoint: dsn})
		if err == nil || !strings.Contains(err.Error(), "cockroach:// endpoint is required") || strings.Contains(err.Error(), "secret") {
			t.Fatalf("unexpected validation error: %v", err)
		}
	}
}
