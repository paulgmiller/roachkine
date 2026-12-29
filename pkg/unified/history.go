package unified

import (
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"math/big"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/paulgmiller/roachkine/pkg/server"
)

type head struct {
	revision         int64
	stamp, born, now string
}

func (h *head) read(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, domain string) error {
	return q.QueryRow(ctx, `SELECT revision,crdb_internal_mvcc_timestamp::STRING,born::STRING,cluster_logical_timestamp()::STRING FROM rk_unified WHERE domain=$1 AND kind=0 AND key=''`, domain).Scan(&h.revision, &h.stamp, &h.born, &h.now)
}

// Collisions evict entries. The full identity must match before using a hit.
type stampEntry struct {
	domain   string
	revision int64
	stamp    string
}

type stampCache struct {
	mu    sync.RWMutex
	slots [8192]stampEntry
}

var cacheSeed = maphash.MakeSeed()

func (c *stampCache) slot(domain string, revision int64) *stampEntry {
	return &c.slots[(maphash.String(cacheSeed, domain)+uint64(revision))%uint64(len(c.slots))]
}

func (c *stampCache) put(domain string, revision int64, stamp string) {
	c.mu.Lock()
	*c.slot(domain, revision) = stampEntry{domain, revision, stamp}
	c.mu.Unlock()
}

func (c *stampCache) get(domain string, revision int64) string {
	c.mu.RLock()
	e := *c.slot(domain, revision)
	c.mu.RUnlock()
	if e.domain == domain && e.revision == revision {
		return e.stamp
	}
	return ""
}

// Cockroach encodes a nonnegative 31-bit logical clock in ten decimal
// places. Pack it immediately below wall nanoseconds to skip invalid HLCs.
func ticks(stamp string) *big.Int {
	r := new(big.Rat)
	if !hlcPattern.MatchString(stamp) {
		return nil
	}
	if _, ok := r.SetString(stamp); !ok {
		return nil
	}
	scale := big.NewInt(10000000000)
	r.Mul(r, new(big.Rat).SetInt(scale))
	if !r.IsInt() {
		return nil
	}
	wall, logical := new(big.Int), new(big.Int)
	wall.QuoRem(r.Num(), scale, logical)
	if logical.BitLen() > 31 {
		return nil
	}
	return wall.Lsh(wall, 31).Add(wall, logical)
}

func decimalHLC(t *big.Int) string {
	return fmt.Sprintf("%s.%010d", new(big.Int).Rsh(t, 31), t.Uint64()&0x7fffffff)
}

// The counter changes exactly once per committed mutation. Its MVCC
// timestamp is therefore also the object's commit timestamp, even on delete.
func (b *backend) resolve(ctx context.Context, h head, want int64, op string) (string, error) {
	lo, hi, now := ticks(h.born), ticks(h.stamp), ticks(h.now)
	if lo == nil || hi == nil || now == nil {
		return "", errors.New("invalid database HLC")
	}
	cutoff := now.Sub(now, new(big.Int).Lsh(big.NewInt(b.history.Nanoseconds()), 31))
	if cutoff.Cmp(lo) > 0 {
		lo.Set(cutoff)
	}
	if hi.Cmp(lo) < 0 {
		return "", server.ErrCompacted
	}
	if want == h.revision {
		b.metrics.WithLabelValues(op + "_head").Inc()
		return h.stamp, nil
	}
	if stamp := b.recent.get(b.domain, want); stamp != "" {
		at := ticks(stamp)
		if at == nil {
			return "", errors.New("invalid cached HLC")
		}
		if at.Cmp(lo) < 0 {
			return "", server.ErrCompacted
		}
		b.metrics.WithLabelValues(op + "_cache").Inc()
		return stamp, nil
	}
	b.metrics.WithLabelValues(op + "_search").Inc()
	one := big.NewInt(1)
	hi.Sub(hi, one)
	for lo.Cmp(hi) <= 0 {
		at := new(big.Int).Add(lo, hi)
		at.Rsh(at, 1)
		// Pagination frequently trails by just one or two concurrent writes.
		if h.revision-want <= 2 {
			at.Set(hi)
		}
		var rev int64
		var stamp string
		b.metrics.WithLabelValues(op + "_probe").Inc()
		err := b.pool.QueryRow(ctx, `SELECT revision,crdb_internal_mvcc_timestamp::STRING FROM rk_unified AS OF SYSTEM TIME `+decimalHLC(at)+` WHERE domain=$1 AND kind=0 AND key=''`, b.domain).Scan(&rev, &stamp)
		// The initialization transaction can commit later than its proposed time.
		if errors.Is(err, pgx.ErrNoRows) || err == nil && rev < want {
			lo.Add(at, one)
			continue
		}
		if err != nil {
			return "", translate(err)
		}
		commit := ticks(stamp)
		if commit == nil || commit.Cmp(at) > 0 {
			return "", errors.New("invalid counter commit time")
		}
		if commit.Cmp(lo) < 0 {
			return "", server.ErrCompacted
		}
		if rev == want {
			b.recent.put(b.domain, want, stamp)
			return stamp, nil
		}
		h.revision = rev
		hi.Sub(commit, one)
	}
	return "", server.ErrCompacted
}
