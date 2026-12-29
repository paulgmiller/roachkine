package unified

import (
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

const benchDomain = "/registry/pods"
const benchObject = 2
const benchAnchor = 1

// Zone preferences may take longer to converge than a short fixture load.
// Wait for all the fixture's ranges, including secondary index spans.
func settleLeases(t *testing.T, b *backend) {
	t.Helper()
	for range 15 {
		const misplaced = "SELECT range_id FROM [SHOW RANGES FROM TABLE rk_unified WITH DETAILS] WHERE lease_holder<>1"
		var moved int
		if err := b.pool.QueryRow(t.Context(), "SELECT count(*) FROM ("+misplaced+")").Scan(&moved); err != nil {
			t.Fatal(err)
		}
		if moved == 0 {
			return
		}
		if _, err := b.pool.Exec(t.Context(), "ALTER RANGE RELOCATE LEASE TO 1 FOR "+misplaced); err != nil {
			t.Fatal(err)
		}
		time.Sleep(300 * time.Millisecond)
	}
	t.Fatal("leases did not settle")
}

func checkLayout(t *testing.T, b *backend, phase string) {
	t.Helper()
	for _, key := range []string{"0,0,''", fmt.Sprintf("%d,2000000,''", benchAnchor), fmt.Sprintf("%d,0,'/registry/pods/bench/00000'", benchObject), fmt.Sprintf("%d,0,'/registry/pods/bench/09999'", benchObject)} {
		var id, store int
		if err := b.pool.QueryRow(t.Context(), "SELECT range_id,lease_holder FROM [SHOW RANGE FROM TABLE rk_unified FOR ROW ('/registry/pods',"+key+")]").Scan(&id, &store); err != nil {
			t.Fatal(err)
		}
		t.Log(phase, key, id, store)
		if store != 1 {
			t.Fatalf("unexpected leaseholder %d", store)
		}
	}
}

func loadHistory(t *testing.T, b *backend, depth int) int64 {
	ctx := t.Context()
	for _, stmt := range []string{
		"ALTER TABLE rk_unified CONFIGURE ZONE USING constraints=COPY FROM PARENT,lease_preferences='[[+host=n1]]'",
		"ALTER TABLE rk_unified SPLIT AT VALUES ('/registry/pods'),('/registry/pods0')",
		fmt.Sprintf("ALTER TABLE rk_unified SPLIT AT VALUES ('/registry/pods',%d,0,'/registry/pods/bench/05000')", benchObject),
	} {
		if _, e := b.pool.Exec(ctx, stmt); e != nil {
			t.Fatal(e)
		}
	}
	// Only batch boundaries in the synthetic prefix represent snapshots.
	for start := 1; start < depth+10001; start += 1000 {
		if e := b.retry(ctx, func(tx pgx.Tx) error {
			q := new(pgx.Batch)
			const source = ` FROM (SELECT x,('/registry/pods/bench/'||lpad(mod(x-2,10000)::STRING,5,'0'))::BYTES AS k FROM generate_series($1::INT8+1,$1::INT8+1000) s(x))`
			q.Queue(fmt.Sprintf(`UPSERT INTO rk_unified(domain,kind,key,value,create_revision,mod_revision,version,lease)
   SELECT '/registry/pods',%d,k,repeat(md5(x::STRING),128)::BYTES,mod(x-2,10000)+2,x,1+((x-2)//10000),0`, benchObject)+source, start)
			q.Queue(fmt.Sprintf(`INSERT INTO rk_unified(domain,kind,seq,revision,event_key,operation)
   SELECT '/registry/pods',%d,x,x,k,IF(x<=10001,'create','update')`, benchAnchor)+source, start)
			q.Queue("UPDATE rk_unified SET revision=$1 WHERE domain=$2 AND kind=0", start+1000, benchDomain)
			return tx.SendBatch(ctx, q).Close()
		}); e != nil {
			t.Fatal(e)
		}
		if start%100000 == 1 {
			t.Log("loaded", start+1000)
		}
	}
	settleLeases(t, b)
	return int64(depth + 10001)
}

func TestLayoutHistory(t *testing.T) {
	if os.Getenv("RK_LAYOUT_BENCH") == "" {
		t.Skip("requires disposable three-node layout cluster")
	}
	db, _ := openDatabase(t, "", false)
	b := scope(t, db, "pods")
	depth := 10000
	if os.Getenv("RK_MILLION") != "" {
		depth = 1000000
	}
	head := loadHistory(t, b, depth)
	checkLayout(t, b, "before")
	ctx := t.Context()
	for trial := range 3 {
		for _, op := range []string{"count", "keys", "list", "churn", "update"} {
			n := 30
			if op == "update" {
				n = 400
			}
			if op == "churn" {
				n = 100
			}
			if op == "list" {
				n = 5
			}
			samples := make([]time.Duration, n)
			start := time.Now()
			if op == "update" {
				writeLayout(t, b, head, samples)
				head += int64(n)
			} else {
				for i := range n {
					now := time.Now()
					switch op {
					case "churn":
						key := "/registry/pods/temp/a"
						r, e := b.Create(ctx, key, make([]byte, 4096), 0)
						if e != nil {
							t.Fatal(e)
						}
						rr, _, ok, e := b.Delete(ctx, key, r)
						if e != nil || !ok || rr != head+2 {
							t.Fatal(rr, e)
						}
						head = rr
					case "count":
						r, c, e := b.Count(ctx, "/registry/pods/bench/", "/registry/pods/bench0", 0)
						if e != nil || r != head || c != 10000 {
							t.Fatal(c, r, e)
						}
					default:
						r, rows, e := b.List(ctx, "/registry/pods/bench/", "/registry/pods/bench0", 0, 0, op == "keys")
						if e != nil || r != head || len(rows) != 10000 {
							t.Fatal(len(rows), r, e)
						}
					}
					samples[i] = time.Since(now)
				}
			}
			elapsed := time.Since(start)
			slices.Sort(samples)
			t.Logf("trial=%d %s rate=%.2f p50=%.3f p99=%.3f", trial, op, float64(n)/elapsed.Seconds(), float64(samples[n/2])/1e6, float64(samples[n*99/100])/1e6)
		}
	}
	checkLayout(t, b, "after")
}

func writeLayout(t *testing.T, b *backend, head int64, samples []time.Duration) {
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Go(func() {
			key := fmt.Sprintf("/registry/pods/bench/%05d", w*3000)
			_, kv, e := b.Get(t.Context(), key, 0, false)
			if e != nil || kv == nil {
				t.Error(e)
				return
			}
			v := make([]byte, 4096)
			for j := w; j < len(samples); j += 4 {
				v[0]++
				start := time.Now()
				r, next, ok, e := b.Update(t.Context(), key, v, kv.ModRevision, 0)
				samples[j] = time.Since(start)
				if e != nil || !ok || r <= head {
					t.Error(r, ok, e)
					return
				}
				kv = next
			}
		})
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
}

// Compare otherwise identical cleanup batches with and without the hot
// counter lock. Use independent fixtures to avoid reusing compacted rows.
func TestLayoutCompaction(t *testing.T) {
	if os.Getenv("RK_LAYOUT_BENCH") == "" {
		t.Skip("requires disposable three-node layout cluster")
	}
	for _, shared := range []bool{true, false} {
		t.Run(fmt.Sprintf("lock-counter-%v", shared), func(t *testing.T) {
			db, _ := openDatabase(t, "", false)
			b := scope(t, db, "pods")
			head := loadHistory(t, b, 10000)
			checkLayout(t, b, "before")
			b.history = time.Nanosecond
			for i := range 3 {
				done := make(chan error, 1)
				start := time.Now()
				go func() {
					for j := 0; j < 10; j++ {
						var err error
						if shared {
							err = b.retry(t.Context(), func(tx pgx.Tx) error {
								if _, e := tx.Exec(t.Context(), `SELECT revision FROM rk_unified WHERE kind=0 AND seq=0 AND key='' AND domain=$1 FOR UPDATE`, benchDomain); e != nil {
									return e
								}
								n, e := pruneTx(t.Context(), tx, benchDomain, b.history)
								if e == nil && n != pruneLimit {
									return fmt.Errorf("pruned %d", n)
								}
								return e
							})
						} else {
							var n int64
							n, err = b.pruneBatch(t.Context(), benchDomain)
							if err == nil && n != pruneLimit {
								err = fmt.Errorf("pruned %d", n)
							}
						}
						if err != nil {
							done <- err
							return
						}
						time.Sleep(30 * time.Millisecond)
					}
					done <- nil
				}()
				samples := make([]time.Duration, 400)
				writeLayout(t, b, head, samples)
				elapsed := time.Since(start)
				if e := <-done; e != nil {
					t.Fatal(e)
				}
				head += 400
				slices.Sort(samples)
				t.Logf("trial=%d lock=%t rate=%.2f p99=%.3f cleanup=5000", i, shared, 400/elapsed.Seconds(), float64(samples[395])/1e6)
			}
			checkLayout(t, b, "after")
			var floor, actual int64
			if e := b.pool.QueryRow(t.Context(), "SELECT c.revision,w.revision "+watermarks, benchDomain).Scan(&actual, &floor); e != nil || floor != 15000 || actual != head {
				t.Fatal(e, floor, actual, head)
			}
		})
	}
}
