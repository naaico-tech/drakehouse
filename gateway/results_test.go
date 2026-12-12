package main

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc/metadata"
)

func TestCacheAge(t *testing.T) {
	for _, c := range []struct {
		v    string
		want time.Duration
	}{{"", 0}, {"60s", time.Minute}, {"nonsense", 0}, {"-5s", 0}, {"1000h", maxCacheAge}} {
		ctx := context.Background()
		if c.v != "" {
			ctx = metadata.NewIncomingContext(ctx, metadata.Pairs(cacheHeader, c.v))
		}
		if got := cacheAge(ctx); got != c.want {
			t.Errorf("%q: got %v, want %v", c.v, got, c.want)
		}
	}
}

func TestFresh(t *testing.T) {
	at := time.Now()
	val := stamp(at, []byte("stream"))
	if s, ok := fresh(val, time.Minute, at.Add(30*time.Second)); !ok || string(s) != "stream" {
		t.Fatal("a result within its age was refused")
	}
	if _, ok := fresh(val, 10*time.Second, at.Add(30*time.Second)); ok {
		t.Fatal("a result older than the reader accepts was returned")
	}
	if _, ok := fresh([]byte("x"), time.Minute, at); ok {
		t.Fatal("a truncated value was returned")
	}
}

func TestMemStore(t *testing.T) {
	ctx := context.Background()
	s := newMemStore(10)
	s.put(ctx, "a", []byte("1234"), time.Minute)
	s.put(ctx, "b", []byte("1234"), time.Nanosecond)
	time.Sleep(time.Millisecond)
	if _, ok := s.get(ctx, "b"); ok {
		t.Fatal("an expired result was returned")
	}
	s.put(ctx, "c", []byte("1234"), time.Minute) // over 10 bytes: the expired b goes first
	if _, ok := s.get(ctx, "a"); !ok || s.size != 8 {
		t.Fatalf("a live result was dropped while an expired one could go (size %d)", s.size)
	}
	s.put(ctx, "a", []byte("12"), time.Minute)
	if s.size != 6 {
		t.Fatalf("replacing a result: size %d, want 6", s.size)
	}
	s.put(ctx, "d", []byte("123456"), time.Minute) // still full: everything goes
	if _, ok := s.get(ctx, "c"); ok || s.size != 6 {
		t.Fatalf("a full store kept old results (size %d)", s.size)
	}
}

// A kept result reads back as the same rows; one over maxResult isn't stored.
func TestKeeper(t *testing.T) {
	defer func(r resultStore, m int) { results, maxResult = r, m }(results, maxResult)
	results, maxResult = newMemStore(1<<20), 1<<16
	schema := arrow.NewSchema([]arrow.Field{{Name: "n", Type: arrow.PrimitiveTypes.Int64}}, nil)
	batch := func(n int) arrow.RecordBatch {
		b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
		defer b.Release()
		for i := range n {
			b.Field(0).(*array.Int64Builder).Append(int64(i))
		}
		return b.NewRecordBatch()
	}
	k := newKeeper(schema)
	for range 3 {
		rec := batch(10)
		k.add(rec)
		rec.Release()
	}
	k.store("small", time.Minute)
	val, ok := results.get(context.Background(), "small")
	if !ok {
		t.Fatal("a small result wasn't stored")
	}
	stream, ok := fresh(val, time.Minute, time.Now())
	if !ok {
		t.Fatal("a just-stored result isn't fresh")
	}
	rdr, err := ipc.NewReader(bytes.NewReader(stream))
	if err != nil {
		t.Fatal(err)
	}
	defer rdr.Release()
	rows := int64(0)
	for rdr.Next() {
		rows += rdr.RecordBatch().NumRows()
	}
	if rows != 30 || !rdr.Schema().Equal(schema) {
		t.Fatalf("read back %d rows of %v, want 30 of %v", rows, rdr.Schema(), schema)
	}

	big := newKeeper(schema)
	rec := batch(20000) // 160 kB of int64, over maxResult
	big.add(rec)
	rec.Release()
	big.store("big", time.Minute)
	if _, ok := results.get(context.Background(), "big"); ok {
		t.Fatal("a result over maxResult was stored")
	}
}

func TestRedisStore(t *testing.T) {
	mr := miniredis.RunT(t)
	s := redisStore{redis.NewClient(&redis.Options{Addr: mr.Addr()})}
	ctx := context.Background()
	if _, ok := s.get(ctx, "k"); ok {
		t.Fatal("a missing key was found")
	}
	s.put(ctx, "k", []byte("v"), time.Minute)
	if v, ok := s.get(ctx, "k"); !ok || string(v) != "v" {
		t.Fatalf("got %q, %v", v, ok)
	}
	if ttl := mr.TTL("k"); ttl != time.Minute {
		t.Fatalf("ttl %v, want 1m", ttl)
	}
	before := stats.cache["error"]
	mr.Close()
	if _, ok := s.get(ctx, "k"); ok || stats.cache["error"] != before+1 {
		t.Fatal("an unreachable Redis should be a counted miss")
	}
}
