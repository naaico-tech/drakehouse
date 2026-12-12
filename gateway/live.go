// Live statements and this gateway's status, for the admin panel's Workers page. The gateway has
// no API of its own for the panel: every liveEvery it writes what it is running to its row in
// control.gateways and takes the kills the panel left for it in control.query_kills. So the page
// and a kill both lag by up to liveEvery, and a statement shorter than that may never show.
package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"log"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const liveEvery = 2 * time.Second

type liveQuery struct {
	id      string
	user    int64 // 0 for the break-glass token
	name    string
	sql     string
	at      time.Time
	running atomic.Bool  // false while it waits for a query slot
	rows    atomic.Int64 // sent to the client so far
	kill    context.CancelCauseFunc
	mu      sync.Mutex
	db      *sql.DB // the instance it runs on, while it holds a slot; guarded by mu
	quack   string  // and that slot's Quack server; guarded by mu
	ran     string  // the Quack server it last ran on, kept after the slot goes back, for the statement log; guarded by mu
}

type liveKey struct{}

// killed is why a statement's context was cancelled when the panel killed it, naming who did.
// It is a gRPC status, so the client and the statement log get its message.
type killed string

func (k killed) Error() string { return "killed by " + string(k) + " from the admin panel" }

func (k killed) GRPCStatus() *status.Status { return status.New(codes.Aborted, k.Error()) }

type live struct {
	mu               sync.Mutex
	seq              int64 // starts at the start time, so a kill left for an earlier process matches nothing
	queries          map[string]*liveQuery
	finished, failed uint64 // statements since the gateway started
}

var inflight = &live{seq: time.Now().UnixNano(), queries: map[string]*liveQuery{}}

// track lists statement q as live until finish. The context it returns is cancelled by a kill.
func (l *live) track(ctx context.Context, q string) (context.Context, *liveQuery) {
	p := caller(ctx)
	if p == nil {
		p = &principal{}
	}
	ctx, kill := context.WithCancelCause(ctx)
	lq := &liveQuery{user: p.user, name: p.name, sql: clip(q, logSQLChars), at: time.Now(), kill: kill}
	l.mu.Lock()
	l.seq++
	lq.id = strconv.FormatInt(l.seq, 36)
	l.queries[lq.id] = lq
	l.mu.Unlock()
	return context.WithValue(ctx, liveKey{}, lq), lq
}

// onSlot records the slot the statement in ctx, if it is tracked, runs on: s once it is
// connected, which also marks it running rather than queued, and nil before the slot is handed
// back. That waits for a kill in progress, so the kill can't hit the slot's next statement.
func onSlot(ctx context.Context, s *slot) {
	if lq, _ := ctx.Value(liveKey{}).(*liveQuery); lq != nil {
		lq.mu.Lock()
		lq.db, lq.quack = nil, ""
		if s != nil {
			lq.db, lq.quack, lq.ran = s.db, s.srv.uri, s.srv.uri
			lq.running.Store(true)
		}
		lq.mu.Unlock()
	}
}

// why returns err, or the kill if that is what ended the statement in ctx.
func why(ctx context.Context, err error) error {
	if k, ok := context.Cause(ctx).(killed); ok && err != nil {
		return k
	}
	return err
}

// finish takes the statement off the list. ctx is the one track returned and err how the
// statement ended; it returns why(ctx, err).
func (l *live) finish(ctx context.Context, lq *liveQuery, err error) error {
	err = why(ctx, err)
	lq.kill(nil) // frees the context; a no-op after a kill
	l.mu.Lock()
	delete(l.queries, lq.id)
	l.finished++
	if err != nil {
		l.failed++
	}
	l.mu.Unlock()
	return err
}

// cancel kills the live statement id on behalf of by; an unknown id has already finished.
// Cancelling its context stops a statement that waits for a slot or sends rows, but not one
// the Quack server is working on: DuckDB sees the interrupt only once the server answers. So
// it also runs a statement of its own on the same instance. Connections of one instance share
// its Quack connection, and the server drops the running statement for a new one.
func (l *live) cancel(id, by string) {
	l.mu.Lock()
	lq := l.queries[id]
	l.mu.Unlock()
	if lq == nil {
		return
	}
	lq.kill(killed(by))
	lq.mu.Lock()
	defer lq.mu.Unlock()
	if lq.db == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := lq.db.Conn(ctx)
	if err != nil {
		log.Printf("kill: %v", err)
		return
	}
	defer conn.Close()
	for _, stmt := range []string{"CONNECT lakeserver", "SELECT 1", "DISCONNECT"} {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn }) // it may still forward to the server: drop it
			return
		}
	}
}

// snapshot returns the gateway's figures, with servers (see pool.status), and its live
// statements, as the JSON the panel reads.
func (l *live) snapshot(servers []map[string]any) (stats, queries []byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	list := make([]map[string]any, 0, len(l.queries))
	for _, q := range l.queries {
		state := "queued"
		if q.running.Load() {
			state = "running"
		}
		q.mu.Lock()
		quack := q.quack
		q.mu.Unlock()
		list = append(list, map[string]any{"id": q.id, "user_id": q.user, "username": q.name, "sql": q.sql, "quack": quack,
			"started_at": q.at.UTC().Format("2006-01-02T15:04:05.000Z"), "state": state, "rows": q.rows.Load()})
	}
	stats, _ = json.Marshal(map[string]any{"servers": servers, "finished": l.finished, "failed": l.failed})
	queries, _ = json.Marshal(list)
	return stats, queries
}

// run reports to control.gateways and takes kills from control.query_kills, every liveEvery.
// The control plane creates both tables; until it has, this logs the error once and keeps trying.
func (l *live) run(pg *sql.DB, p *pool) {
	host, _ := os.Hostname()
	started := time.Now()
	last := ""
	for range time.Tick(liveEvery) {
		stats, queries := l.snapshot(p.status())
		// An update, then an insert the first time: an upsert would need to read the columns it overwrites,
		// and the gateway's login may read only the gateway column.
		args := []any{host, started, string(stats), string(queries)}
		res, err := pg.Exec(`UPDATE control.gateways SET started_at = $2, seen_at = now(),
			stats = $3::jsonb, queries = $4::jsonb WHERE gateway = $1`, args...)
		if err == nil {
			if n, _ := res.RowsAffected(); n == 0 {
				_, err = pg.Exec(`INSERT INTO control.gateways (gateway, started_at, seen_at, stats, queries)
					VALUES ($1, $2, now(), $3::jsonb, $4::jsonb)`, args...)
			}
		}
		if err == nil {
			err = l.takeKills(pg, host)
		}
		msg := ""
		if err != nil {
			msg = err.Error()
		}
		if msg != "" && msg != last {
			log.Printf("reporting to the admin panel failed: %v", err)
		}
		last = msg
	}
}

func (l *live) takeKills(pg *sql.DB, host string) error {
	rows, err := pg.Query("DELETE FROM control.query_kills WHERE gateway = $1 RETURNING query_id, requested_by", host)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, by string
		if err := rows.Scan(&id, &by); err != nil {
			return err
		}
		go l.cancel(id, by) // off this loop: it waits for the Quack server
	}
	return rows.Err()
}
