// The gateway's query slots, spread over every Quack server it attaches. A slot is an embedded
// DuckDB instance with its own ATTACH, and so its own Quack connection, running one query at a
// time: connections of one instance share that connection, and a new query there interrupts the
// running one ("superseded by a new query"). DuckDB fails extra queries with "Out of Memory"
// instead of queueing them, so each server gets a fixed number of slots and further queries wait
// their turn, in order, for up to wait.
//
// Each query goes to the server with the fewest pinned dbt models (see pin.go), then the most free
// slots, then the least working memory, so load spreads and a busy server gets new work last.
// Free slots count only this gateway's statements; working memory, from check, also shows what
// other gateways run there. A statement over lake tables another statement read recently goes
// back to that server while at least half its slots are free, so its file cache stays warm (see
// warm); busier, it is placed like any other. Long statements (see runs) and
// pinned models together hold at most one fewer slots than a server has, so short statements,
// such as dashboards', never wait behind them all. Only servers that answer, run the
// gateway's DuckDB version, have the lake attached and aren't shutting down are in rotation. A server the gateway can't reach leaves rotation until check finds it back;
// queries go to the others, and fail UNAVAILABLE only while none answers.
package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type quackServer struct {
	uri   string
	open  func() (*sql.DB, error)
	slots int
	// Guarded by pool.mu.
	free    []*slot
	down    bool
	pins    int            // dbt models pinned to it now
	long    int            // long statements running on it now
	working int64          // memory its running statements use, without caches; from check
	models  int64          // dbt models pinned to it since the gateway started
	figures map[string]any // its version, limits and memory in use, or why it can't be reached; from check
}

// A slot's db is nil once its Quack connection is lost (or before it was ever made): the next
// query to take it opens a new instance.
type slot struct {
	srv  *quackServer
	db   *sql.DB
	long bool // taken for a long statement; guarded by pool.mu
}

// use is what a slot is taken for: a short statement, a long one, or a pinned model's BEGIN (see
// pin.go). Long statements and pins together stay under heavyCap.
type use int

const (
	useShort use = iota
	useLong
	usePin
)

type waiter struct {
	ch   chan *slot
	u    use
	near *quackServer // see take
}

type pool struct {
	mu      sync.Mutex
	servers []*quackServer
	waiters []waiter // queries waiting for a slot, oldest first; nil is sent when no server is up
	next    int      // where the search for a free slot starts, so ties take turns
	checked bool     // a check has finished with a server
	wait    time.Duration
}

// localVersion is the gateway's own DuckDB version, which its Quack servers must run too; "" skips
// the check (tests).
var localVersion string

var errNoServer = status.Error(codes.Unavailable, "none of the gateway's Quack servers is in rotation (unreachable, "+
	"another DuckDB version, or no lake attached): try again shortly")

// unreachable is connect's error: UNAVAILABLE for the client, with why for the log and the panel only.
type unreachable struct{ why error }

func (u unreachable) Error() string {
	return "the gateway can't reach its Quack server: try again shortly"
}

func (u unreachable) GRPCStatus() *status.Status { return status.New(codes.Unavailable, u.Error()) }

// detail is why err happened, for the log: an unreachable server's own error, else err.
func detail(err error) error {
	if u, ok := err.(unreachable); ok {
		return u.why
	}
	return err
}

// newPool makes slots slots on each server, opening their instances now. A server that isn't up
// yet stays in rotation: the first query to take one of its slots tries again.
func newPool(servers []*quackServer, wait time.Duration) *pool {
	p := &pool{servers: servers, wait: wait}
	for _, srv := range servers {
		for range srv.slots {
			db, err := srv.open()
			if err != nil {
				log.Printf("Quack server %s not reachable yet: %v", srv.uri, err)
			}
			srv.free = append(srv.free, &slot{srv: srv, db: db})
		}
	}
	return p
}

// warm remembers which server last ran a statement over each lake table, by table name, so the
// next statement over that table can go where its files are likely in DuckDB's file cache. Each
// gateway keeps its own.
var warm = keyed[*quackServer]{m: map[[32]byte]*quackServer{}}

// warmFor returns the server that last read one of the tables statement key reads, as the grant
// check cache knows them, or nil.
func warmFor(key [32]byte) *quackServer {
	c, ok := checks.get(key)
	if !ok {
		return nil
	}
	for _, r := range c.reads {
		if srv, ok := warm.get(sha256.Sum256([]byte(dotted(r)))); ok {
			return srv
		}
	}
	return nil
}

// ranOn notes srv as warm for the tables statement key reads.
func ranOn(key [32]byte, srv *quackServer) {
	if c, ok := checks.get(key); ok {
		for _, r := range c.reads {
			warm.put(sha256.Sum256([]byte(dotted(r))), srv)
		}
	}
}

// runs remembers how long each statement last held its slot, by statement text, so one that took
// limit or more takes a slot for long work next time (see heavyCap). A statement seen for the first
// time is short; limit 0 makes every statement short.
var runs = runTimes{keyed: keyed[time.Duration]{m: map[[32]byte]time.Duration{}}, limit: time.Second}

type runTimes struct {
	keyed[time.Duration]
	limit time.Duration
}

func (r *runTimes) use(k [32]byte) use {
	if d, ok := r.get(k); ok && r.limit > 0 && d >= r.limit {
		return useLong
	}
	return useShort
}

// heavyCap is how many pinned models and long statements a server may hold together: one slot
// fewer than it has, so a dbt run or a batch of big scans can't take every slot while short
// statements wait.
func heavyCap(srv *quackServer) int { return max(1, srv.slots-1) }

// take pops a free slot of near, if it is up with at least half its slots free, or else of the
// up server with the fewest pinned models, then the most free slots, or returns nil. A slot for a
// pin or a long statement counts at once, and only below heavyCap. Caller holds mu.
func (p *pool) take(u use, near *quackServer) *slot {
	var best *quackServer
	if near != nil && !near.down && 2*len(near.free) >= near.slots && len(near.free) > 0 &&
		(u == useShort || near.pins+near.long < heavyCap(near)) {
		best = near
	}
	if best == nil {
		best = p.leastBusy(u)
	}
	if best == nil {
		return nil
	}
	p.next = (p.next + 1) % len(p.servers)
	s := best.free[len(best.free)-1]
	best.free = best.free[:len(best.free)-1]
	switch u {
	case usePin:
		best.pins++
		best.models++
	case useLong:
		best.long++
		s.long = true
	}
	return s
}

// leastBusy returns the up server with a free slot for u that has the fewest pinned models, then
// the most free slots, then the least working memory; ties take turns. Caller holds mu.
func (p *pool) leastBusy(u use) *quackServer {
	var best *quackServer
	for i := range p.servers {
		srv := p.servers[(p.next+i)%len(p.servers)]
		if u != useShort && srv.pins+srv.long >= heavyCap(srv) {
			continue
		}
		if !srv.down && len(srv.free) > 0 && (best == nil || srv.pins < best.pins ||
			srv.pins == best.pins && (len(srv.free) > len(best.free) ||
				len(srv.free) == len(best.free) && srv.working < best.working)) {
			best = srv
		}
	}
	return best
}

// handOut gives free slots to waiting queries, oldest first, passing over a pin or long statement
// that no server may take now. Caller holds mu.
func (p *pool) handOut() {
	for i := 0; i < len(p.waiters); {
		s := p.take(p.waiters[i].u, p.waiters[i].near)
		if s == nil {
			i++
			continue
		}
		p.waiters[i].ch <- s
		p.waiters = append(p.waiters[:i], p.waiters[i+1:]...)
	}
}

func (p *pool) anyUp() bool {
	for _, srv := range p.servers {
		if !srv.down {
			return true
		}
	}
	return false
}

// acquire takes a slot, or fails with RESOURCE_EXHAUSTED after waiting too long, UNAVAILABLE if
// no server is up, or the context's error if the client gives up first. Hand it back with release.
func (p *pool) acquire(ctx context.Context) (*slot, error) { return p.acquireFor(ctx, useShort) }

// acquireFor is acquire, for use u; hand a pin's slot back with unpin.
func (p *pool) acquireFor(ctx context.Context, u use) (*slot, error) {
	return p.acquireNear(ctx, u, nil)
}

// acquireNear is acquireFor, preferring near (see take).
func (p *pool) acquireNear(ctx context.Context, u use, near *quackServer) (*slot, error) {
	p.mu.Lock()
	if s := p.take(u, near); s != nil {
		p.mu.Unlock()
		stats.waited(0)
		return s, nil
	}
	if !p.anyUp() {
		p.mu.Unlock()
		return nil, errNoServer
	}
	w := make(chan *slot, 1)
	p.waiters = append(p.waiters, waiter{w, u, near})
	p.mu.Unlock()

	start := time.Now()
	stats.queued(1)
	defer func() { stats.queued(-1); stats.waited(time.Since(start)) }()
	t := time.NewTimer(p.wait)
	defer t.Stop()
	var err error
	select {
	case s := <-w:
		if s == nil {
			return nil, errNoServer
		}
		return s, nil
	case <-t.C:
		err = status.Errorf(codes.ResourceExhausted, "gateway busy: waited %s for one of %d query slots", p.wait, p.capacity())
	case <-ctx.Done():
		err = status.FromContextError(ctx.Err()).Err()
	}
	p.mu.Lock()
	for i, x := range p.waiters {
		if x.ch == w {
			p.waiters = append(p.waiters[:i], p.waiters[i+1:]...)
			w = nil
			break
		}
	}
	p.mu.Unlock()
	if w != nil { // a slot was handed over just as it gave up
		if s := <-w; s != nil && u == usePin {
			p.unpin(s)
		} else if s != nil {
			p.release(s)
		}
	}
	return nil, err
}

// release hands a slot back, to the oldest waiting query if there is one.
func (p *pool) release(s *slot) {
	p.mu.Lock()
	if s.long {
		s.srv.long--
		s.long = false
	}
	s.srv.free = append(s.srv.free, s)
	p.handOut()
	p.mu.Unlock()
}

// unpin hands back a pinned model's slot.
func (p *pool) unpin(s *slot) {
	p.mu.Lock()
	s.srv.pins--
	s.srv.free = append(s.srv.free, s)
	p.handOut()
	p.mu.Unlock()
}

// setDown takes srv out of rotation, or puts it back. With no server left up, waiting queries fail.
func (p *pool) setDown(srv *quackServer, down bool, why error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if down && !srv.down {
		log.Printf("Quack server %s out of rotation: %v", srv.uri, detail(why))
	} else if !down && srv.down {
		log.Printf("Quack server %s back in rotation", srv.uri)
	}
	srv.down = down
	if !down {
		p.handOut()
	} else if !p.anyUp() {
		for _, w := range p.waiters {
			w.ch <- nil
		}
		p.waiters = nil
	}
}

// capacity returns the slots on servers in rotation.
func (p *pool) capacity() int {
	total, _ := p.counts()
	return total
}

// counts returns the slots on servers in rotation, and how many of them are free.
func (p *pool) counts() (total, free int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, srv := range p.servers {
		if !srv.down {
			total, free = total+srv.slots, free+len(srv.free)
		}
	}
	return total, free
}

// connect returns a connection of s's instance CONNECT-ed to its Quack server, with first run on
// it. CONNECT itself succeeds even if the server has restarted since the instance attached it;
// first, the session's first statement there, is what fails ("Invalid connection id"). Then it
// opens a new instance in place of s.db and tries once more. Errors are unreachable: UNAVAILABLE,
// with their details for the log only.
func (s *slot) connect(ctx context.Context, first string) (*sql.Conn, error) {
	for try := 0; ; try++ {
		var err error
		if s.db == nil {
			s.db, err = s.srv.open()
		}
		if err == nil {
			var conn *sql.Conn
			if conn, err = s.db.Conn(ctx); err == nil {
				if _, err = conn.ExecContext(ctx, "CONNECT lakeserver"); err == nil {
					if _, err = conn.ExecContext(ctx, first); err == nil {
						return conn, nil
					}
				}
				conn.Close()
			}
			if ctx.Err() != nil {
				return nil, status.FromContextError(ctx.Err()).Err()
			}
			s.db.Close()
			s.db = nil
		}
		if try == 1 {
			return nil, unreachable{err}
		}
	}
}

// disconnect ends conn's session on the Quack server; a connection that can't is dropped, since it
// would keep forwarding to the server.
func disconnect(conn *sql.Conn) {
	if _, err := conn.ExecContext(context.Background(), "DISCONNECT"); err != nil {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	}
	conn.Close()
}

// check asks each Quack server for its version, limits and memory in use, through a free slot of
// its own: a server out of rotation goes back once it answers, and one that doesn't answer leaves.
// A server whose slots are all busy is running queries, so it keeps its state and last figures.
func (p *pool) check(ctx context.Context) {
	for _, srv := range p.servers {
		p.mu.Lock()
		var s *slot
		if n := len(srv.free); n > 0 {
			s, srv.free = srv.free[n-1], srv.free[:n-1]
		}
		p.mu.Unlock()
		if s == nil {
			continue
		}
		fig, err := s.probe(ctx)
		if ctx.Err() != nil { // the check itself was given up on: that says nothing about the server
			p.release(s)
			return
		}
		p.mu.Lock()
		srv.figures = fig
		if w, ok := fig["working_bytes"].(int64); ok {
			srv.working = w
		}
		p.checked = true
		p.mu.Unlock()
		p.setDown(srv, err != nil, err)
		p.release(s)
	}
}

func (s *slot) probe(ctx context.Context) (map[string]any, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	conn, err := s.connect(ctx, "SELECT 1")
	if err != nil {
		return map[string]any{"error": strings.SplitN(detail(err).Error(), "\n", 2)[0]}, err
	}
	defer disconnect(conn)
	var version, limit string
	var threads, memory, working, spill int64
	var lake, draining bool
	err = conn.QueryRowContext(ctx, "SELECT version(), current_setting('memory_limit'), current_setting('threads')::BIGINT, "+
		"(SELECT coalesce(sum(memory_usage_bytes), 0)::BIGINT FROM duckdb_memory()), "+
		// what running statements use: the file and metadata caches fill memory on an idle server too
		"(SELECT coalesce(sum(memory_usage_bytes), 0)::BIGINT FROM duckdb_memory() WHERE tag NOT IN ('EXTERNAL_FILE_CACHE', 'OBJECT_CACHE')), "+
		"(SELECT coalesce(sum(temporary_storage_bytes), 0)::BIGINT FROM duckdb_memory()), "+
		"EXISTS (SELECT 1 FROM duckdb_databases() WHERE database_name = 'lake'), "+
		// made when the server is stopping (see quack/server.py): it finishes what runs, takes nothing new
		"EXISTS (SELECT 1 FROM duckdb_tables() WHERE database_name = 'memory' AND schema_name = 'main' AND table_name = 'draining')").
		Scan(&version, &limit, &threads, &memory, &working, &spill, &lake, &draining)
	if err != nil {
		return map[string]any{"error": err.Error()}, err
	}
	fig := map[string]any{"version": version, "memory_limit": limit, "threads": threads, "memory_bytes": memory,
		"working_bytes": working, "spill_bytes": spill}
	// A model must see what the models before it wrote, wherever they ran: only the lake is shared.
	switch {
	case draining:
		err = errors.New("it is shutting down")
	case !lake:
		err = errors.New("it has no lake attached")
	case localVersion != "" && version != localVersion:
		err = fmt.Errorf("it runs DuckDB %s, the gateway %s", version, localVersion)
	}
	if err != nil {
		fig["error"] = err.Error()
	}
	return fig, err
}

// ready reports whether any Quack server answered the last check (which runs every liveEvery). It
// doesn't check them itself: on a busy server a check outlasts a readiness probe's timeout, and a
// gateway taken out of the edge's rotation loses its dbt sessions' pins.
func (p *pool) ready() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.checked && p.anyUp()
}

// status returns each server as the admin panel shows it.
func (p *pool) status() []map[string]any {
	p.mu.Lock()
	defer p.mu.Unlock()
	list := make([]map[string]any, 0, len(p.servers))
	for _, srv := range p.servers {
		list = append(list, map[string]any{"uri": srv.uri, "up": !srv.down, "slots": srv.slots,
			"running": srv.slots - len(srv.free), "figures": srv.figures, "pinned": srv.pins, "models": srv.models})
	}
	return list
}
