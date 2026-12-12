// The result cache. A statement sent with an x-limnos-cache header, a duration such as 60s, is
// answered from a stored result when the same text ran at the same lake snapshot within that
// age, after the caller's grants have passed (see DoGetStatement). Only lake reads on a default
// Quack session qualify (see verdict), so a result can't differ between callers; the age bounds
// what a snapshot doesn't, such as now() or random(). Results live in the gateway's memory, or
// with REDIS_URL in Redis, shared by every gateway.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc/metadata"
)

const (
	cacheHeader  = "x-limnos-cache"
	maxCacheAge  = 24 * time.Hour
	storeTimeout = 250 * time.Millisecond // a slow store costs a miss, not a slow statement
)

type resultStore interface {
	get(ctx context.Context, key string) ([]byte, bool)
	put(ctx context.Context, key string, val []byte, ttl time.Duration)
}

var (
	results   resultStore // nil: off
	maxResult int         // bytes of Arrow IPC; a bigger result isn't stored
)

// cacheAge is the age the client accepts a cached result at, or 0 for none.
func cacheAge(ctx context.Context) time.Duration {
	md, _ := metadata.FromIncomingContext(ctx)
	v := md.Get(cacheHeader)
	if len(v) == 0 {
		return 0
	}
	d, err := time.ParseDuration(v[0])
	if err != nil || d <= 0 {
		return 0
	}
	return min(d, maxCacheAge)
}

func resultKey(q string, snap uint64) string {
	return fmt.Sprintf("limnos:result:%x:%d", sha256.Sum256([]byte(q)), snap)
}

// stamp prefixes an Arrow IPC stream with when its statement ran, so a reader accepting a shorter
// age than the writer did never gets an older result.
func stamp(at time.Time, stream []byte) []byte {
	return append(binary.BigEndian.AppendUint64(nil, uint64(at.UnixNano())), stream...)
}

// fresh returns the stream in a stamped value if it is at most age old.
func fresh(val []byte, age time.Duration, now time.Time) ([]byte, bool) {
	if len(val) < 8 || now.Sub(time.Unix(0, int64(binary.BigEndian.Uint64(val)))) > age {
		return nil, false
	}
	return val[8:], true
}

// keeper collects a result as an Arrow IPC stream while it stays within maxResult.
type keeper struct {
	buf  bytes.Buffer
	w    *ipc.Writer
	at   time.Time
	over bool
}

func newKeeper(s *arrow.Schema) *keeper {
	k := &keeper{at: time.Now()}
	k.w = ipc.NewWriter(&k.buf, ipc.WithSchema(s))
	return k
}

func (k *keeper) add(rec arrow.RecordBatch) {
	if k == nil || k.over {
		return
	}
	if err := k.w.Write(rec); err != nil || k.buf.Len() > maxResult {
		k.over = true
		k.buf = bytes.Buffer{}
	}
}

// store puts the whole result under key for age. It runs after the client has the result, so it
// doesn't use the call's context.
func (k *keeper) store(key string, age time.Duration) {
	if k == nil {
		return
	}
	if k.over || k.w.Close() != nil || k.buf.Len() > maxResult {
		stats.cached("too_big")
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), storeTimeout)
	defer cancel()
	results.put(ctx, key, stamp(k.at, k.buf.Bytes()), age)
	stats.cached("stored")
}

// memStore keeps results in the gateway's memory, max bytes in all.
type memStore struct {
	mu        sync.Mutex
	m         map[string]memEntry
	size, max int
}

type memEntry struct {
	val   []byte
	until time.Time
}

func newMemStore(max int) *memStore { return &memStore{m: map[string]memEntry{}, max: max} }

func (s *memStore) get(_ context.Context, k string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.m[k]
	if !ok || time.Now().After(e.until) {
		return nil, false
	}
	return e.val, true
}

func (s *memStore) put(_ context.Context, k string, v []byte, ttl time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if old, ok := s.m[k]; ok {
		s.size -= len(old.val)
		delete(s.m, k)
	}
	if s.size+len(v) > s.max {
		for k, e := range s.m {
			if now.After(e.until) {
				s.size -= len(e.val)
				delete(s.m, k)
			}
		}
	}
	if s.size+len(v) > s.max { // shortcut: drops everything when still full, use an LRU if the hit rate suffers
		clear(s.m)
		s.size = 0
	}
	s.m[k] = memEntry{v, now.Add(ttl)}
	s.size += len(v)
}

// redisStore keeps results in Redis, shared by every gateway; Redis evicts by its own policy.
// An unreachable Redis costs misses, counted as errors, never a failed statement.
type redisStore struct{ c *redis.Client }

func (s redisStore) get(ctx context.Context, k string) ([]byte, bool) {
	ctx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()
	b, err := s.c.Get(ctx, k).Bytes()
	if err != nil {
		if !errors.Is(err, redis.Nil) {
			stats.cached("error")
		}
		return nil, false
	}
	return b, true
}

func (s redisStore) put(ctx context.Context, k string, v []byte, ttl time.Duration) {
	if err := s.c.Set(ctx, k, v, ttl).Err(); err != nil {
		stats.cached("error")
	}
}
