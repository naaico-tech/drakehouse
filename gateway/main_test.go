package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestQuote(t *testing.T) {
	if got := quote("it's"); got != "'it''s'" {
		t.Fatalf("quote: got %s", got)
	}
}

// A lost Quack connection: connect opens a new instance in place of the old one and tries once
// more, and a nil (never opened) instance is opened first. Here CONNECT always fails, as no
// Quack server is attached, so both end UNAVAILABLE and the slot is left to be opened again.
// check then takes the server out of rotation, and ready says no.
func TestConnectReopens(t *testing.T) {
	opened := 0
	srv := &quackServer{uri: "quack:nowhere", slots: 1, open: func() (*sql.DB, error) { opened++; return sql.Open("duckdb", "") }}
	p := newPool([]*quackServer{srv}, time.Second)
	s := srv.free[0] // newPool opened it: the first count
	if _, err := s.connect(context.Background(), "SELECT 1"); status.Code(err) != codes.Unavailable || s.db != nil || opened != 2 {
		t.Fatalf("got %v, instance %v, %d opened; want UNAVAILABLE, nil, 2", err, s.db, opened)
	}
	opened = 0
	if _, err := s.connect(context.Background(), "SELECT 1"); status.Code(err) != codes.Unavailable || opened != 2 {
		t.Fatalf("nil instance: got %v, %d opened; want UNAVAILABLE, 2", err, opened)
	}
	p.check(context.Background())
	if p.ready() || !srv.down || len(srv.free) != 1 {
		t.Fatal("ready without a Quack server, or it stayed in rotation, or the slot wasn't handed back")
	}
	if _, err := p.acquire(context.Background()); status.Code(err) != codes.Unavailable {
		t.Fatalf("no server up: got %v, want UNAVAILABLE", err)
	}
	srv.open = func() (*sql.DB, error) { return nil, errors.New("connection refused") }
	if _, err := s.connect(context.Background(), "SELECT 1"); status.Code(err) != codes.Unavailable || strings.Contains(err.Error(), "refused") {
		t.Fatalf("server down: got %v, want UNAVAILABLE without details", err)
	}
}

// Queries go to the server with the most free slots, ties taking turns; when every slot is busy
// they wait, oldest first, and a slot handed back goes to the oldest. A server out of rotation
// gets nothing, and waiting queries fail UNAVAILABLE once no server is left.
func TestPoolSpreads(t *testing.T) {
	none := func() (*sql.DB, error) { return nil, nil }
	a, b := &quackServer{uri: "a", slots: 2, open: none}, &quackServer{uri: "b", slots: 2, open: none}
	p := newPool([]*quackServer{a, b}, time.Second)
	ctx := context.Background()
	var got []string
	var held []*slot
	for range 4 {
		s, err := p.acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		got, held = append(got, s.srv.uri), append(held, s)
	}
	if strings.Join(got, "") != "abab" {
		t.Fatalf("placement %v, want alternating a, b", got)
	}
	if total, free := p.counts(); total != 4 || free != 0 {
		t.Fatalf("counts %d, %d; want 4 total, 0 free", total, free)
	}
	waited := make(chan *slot)
	go func() { s, _ := p.acquire(ctx); waited <- s }()
	for p.mu.Lock(); len(p.waiters) == 0; p.mu.Lock() {
		p.mu.Unlock()
		time.Sleep(time.Millisecond)
	}
	p.mu.Unlock()
	p.release(held[1]) // a slot of b
	if s := <-waited; s != held[1] {
		t.Fatal("the waiting query didn't get the slot handed back")
	}
	p.release(held[1])
	p.release(held[0])
	p.release(held[2])
	p.setDown(a, true, errors.New("gone"))
	if s, _ := p.acquire(ctx); s == nil || s.srv != b {
		t.Fatal("a server out of rotation got a query")
	}
	cctx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if _, err := p.acquire(cctx); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("all of b busy: got %v, want the client's deadline", err)
	}
	go func() { _, err := p.acquire(ctx); waited <- &slot{srv: &quackServer{uri: status.Code(err).String()}} }()
	for p.mu.Lock(); len(p.waiters) == 0; p.mu.Lock() {
		p.mu.Unlock()
		time.Sleep(time.Millisecond)
	}
	p.mu.Unlock()
	p.setDown(b, true, errors.New("gone"))
	if s := <-waited; s.srv.uri != codes.Unavailable.String() {
		t.Fatalf("waiting when the last server left: got %s, want Unavailable", s.srv.uri)
	}
}

// Long statements and pinned models together hold one fewer slots than a server has, so a short
// statement still gets one; a long one waits until another long one is done.
func TestLongLeaveRoom(t *testing.T) {
	none := func() (*sql.DB, error) { return nil, nil }
	srv := &quackServer{uri: "a", slots: 3, open: none}
	p := newPool([]*quackServer{srv}, time.Second)
	ctx := context.Background()
	pin, err := p.acquireFor(ctx, usePin)
	if err != nil {
		t.Fatal(err)
	}
	long, err := p.acquireFor(ctx, useLong)
	if err != nil {
		t.Fatal(err)
	}
	cctx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if _, err := p.acquireFor(cctx, useLong); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("a third heavy statement on 3 slots: got %v, want to wait", err)
	}
	waited := make(chan *slot)
	go func() { s, _ := p.acquireFor(ctx, useLong); waited <- s }()
	for p.mu.Lock(); len(p.waiters) == 0; p.mu.Lock() {
		p.mu.Unlock()
		time.Sleep(time.Millisecond)
	}
	p.mu.Unlock()
	short, err := p.acquire(ctx) // passes the waiting long statement
	if err != nil {
		t.Fatalf("a short statement with a slot left: %v", err)
	}
	p.release(short)
	p.release(long)
	if s := <-waited; s == nil || !s.long || srv.long != 1 {
		t.Fatalf("the waiting long statement didn't get the long slot back: %v, long %d", s, srv.long)
	}
	p.unpin(pin)
}

func TestRunsClassify(t *testing.T) {
	r := runTimes{keyed: keyed[time.Duration]{m: map[[32]byte]time.Duration{}}, limit: time.Second}
	fast, slow, unseen := [32]byte{1}, [32]byte{2}, [32]byte{3}
	r.put(fast, 50*time.Millisecond)
	r.put(slow, 3*time.Second)
	if r.use(fast) != useShort || r.use(slow) != useLong || r.use(unseen) != useShort {
		t.Fatal("classified wrong")
	}
	r.limit = 0
	if r.use(slow) != useShort {
		t.Fatal("limit 0 should make every statement short")
	}
}

// With pins and free slots equal, the server whose running statements use less memory wins.
func TestPoolPrefersLessWorking(t *testing.T) {
	none := func() (*sql.DB, error) { return nil, nil }
	a, b := &quackServer{uri: "a", slots: 2, open: none}, &quackServer{uri: "b", slots: 2, open: none}
	p := newPool([]*quackServer{a, b}, time.Second)
	a.working, b.working = 900<<20, 100<<20
	ctx := context.Background()
	var got []string
	for range 4 {
		s, err := p.acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, s.srv.uri)
	}
	if strings.Join(got, "") != "baba" {
		t.Fatalf("placement %v, want b first, then free slots deciding", got)
	}
}

// A statement goes to the server that last read its tables while at least half that server's
// slots are free, then like any other; a server out of rotation is never preferred.
func TestPoolWarm(t *testing.T) {
	none := func() (*sql.DB, error) { return nil, nil }
	a, b := &quackServer{uri: "a", slots: 4, open: none}, &quackServer{uri: "b", slots: 4, open: none}
	p := newPool([]*quackServer{a, b}, time.Second)
	ctx := context.Background()
	var got []string
	for range 4 {
		s, err := p.acquireNear(ctx, useShort, b)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, s.srv.uri)
	}
	if strings.Join(got, "") != "bbba" {
		t.Fatalf("placement %v, want b while half free, then a", got)
	}
	p.setDown(b, true, errors.New("gone"))
	if s, _ := p.acquireNear(ctx, useShort, b); s == nil || s.srv != a {
		t.Fatal("a server out of rotation was preferred")
	}

	// Warmth is per table, so another statement over the same table finds the same server.
	clear(checks.m)
	t.Cleanup(func() { clear(checks.m); clear(warm.m) })
	q1, q2, q3 := sha256.Sum256([]byte("one")), sha256.Sum256([]byte("two")), sha256.Sum256([]byte("three"))
	checks.put(q1, checked{1, [][]string{{"lake", "sales", "orders"}}})
	checks.put(q2, checked{1, [][]string{{"lake", "crm", "regions"}, {"lake", "sales", "orders"}}})
	ranOn(q1, b)
	if warmFor(q2) != b || warmFor(q3) != nil {
		t.Fatal("warmth didn't follow the table")
	}
}

// A live statement is listed until it finishes. A kill cancels its context and becomes its
// error, naming who killed it; a statement that ends by itself keeps its own outcome.
func TestLiveKill(t *testing.T) {
	l := &live{queries: map[string]*liveQuery{}}
	ctx, lq := l.track(context.Background(), "SELECT 1")
	if _, list := l.snapshot(nil); !strings.Contains(string(list), `"sql":"SELECT 1"`) || !strings.Contains(string(list), `"state":"queued"`) {
		t.Fatalf("waiting for a slot: %s", list)
	}
	onSlot(ctx, &slot{srv: &quackServer{uri: "quack:q-1:9494"}, db: &sql.DB{}})
	if _, list := l.snapshot(nil); !strings.Contains(string(list), `"state":"running"`) || !strings.Contains(string(list), `"quack":"quack:q-1:9494"`) {
		t.Fatalf("with a slot: %s", list)
	}
	onSlot(ctx, nil) // handed back: a kill now only cancels the context
	l.cancel("no such id", "jane")
	if ctx.Err() != nil {
		t.Fatal("a kill of another statement cancelled this one")
	}
	l.cancel(lq.id, "jane")
	<-ctx.Done()
	if err := l.finish(ctx, lq, ctx.Err()); status.Code(err) != codes.Aborted || !strings.Contains(err.Error(), "killed by jane") {
		t.Fatalf("killed: got %v, want ABORTED naming jane", err)
	}
	if stats, list := l.snapshot(nil); string(list) != "[]" || !strings.Contains(string(stats), `"failed":1`) {
		t.Fatalf("after it finished: %s %s", stats, list)
	}
	ctx, lq = l.track(context.Background(), "SELECT 2")
	if err := l.finish(ctx, lq, nil); err != nil {
		t.Fatalf("finished by itself: %v", err)
	}
}
