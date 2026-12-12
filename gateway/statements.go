// The statement log: each statement the gateway runs or refuses, with who sent it, written to
// control.statement_log. Queries only hand an entry to a buffer; one goroutine writes the buffer
// in batches, so a slow or unreachable database never slows a query down.
package main

import (
	"context"
	"database/sql"
	"log"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/status"
)

const (
	logSQLChars   = 4000            // characters of a statement's SQL that are kept
	logErrorChars = 1000            // and of its error
	logBuffer     = 10000           // entries waiting to be written; more are dropped and counted
	logBatch      = 500             // entries per INSERT
	logEvery      = 2 * time.Second // how often waiting entries are written
)

type logEntry struct {
	at       time.Time
	user     int64 // 0 for the break-glass token
	name     string
	token    int64 // 0 for the break-glass token
	sql      string
	rows     int64 // -1 if it didn't run
	ms       float64
	refused  bool
	errorMsg string
	quack    string // the Quack server it ran on; empty if it never got a slot
}

type statementLog struct {
	pg      *sql.DB
	entries chan logEntry
	dropped atomic.Int64
}

// statements is the gateway's statement log; nil records nothing (as in unit tests).
var statements *statementLog

func newStatementLog(pg *sql.DB) *statementLog {
	return &statementLog{pg: pg, entries: make(chan logEntry, logBuffer)}
}

// record logs statement q of the caller in ctx, which started at start and returned rows rows
// (-1 if it didn't run) or failed with err. Refusals are the codes the refusal metric counts.
// It never blocks: with the buffer full, the entry is dropped.
func (l *statementLog) record(ctx context.Context, q string, start time.Time, rows int64, err error) {
	if rows >= 0 { // it ran: refusals and failures before running would skew the timings
		stats.stage("statement", time.Since(start))
	}
	p := caller(ctx)
	if l == nil || p == nil {
		return
	}
	e := logEntry{at: start, user: p.user, name: p.name, token: p.token, sql: clip(q, logSQLChars), rows: rows,
		ms: float64(time.Since(start).Microseconds()) / 1000}
	if lq, _ := ctx.Value(liveKey{}).(*liveQuery); lq != nil {
		lq.mu.Lock()
		e.quack = lq.ran
		lq.mu.Unlock()
	}
	if err != nil {
		_, e.refused = refusalReasons[status.Code(err)]
		e.errorMsg = clip(status.Convert(err).Message(), logErrorChars)
	}
	select {
	case l.entries <- e:
	default:
		l.dropped.Add(1)
	}
}

// run writes waiting entries every logEvery, or as soon as a batch is full.
func (l *statementLog) run() {
	tick := time.NewTicker(logEvery)
	var batch []logEntry
	for {
		select {
		case e := <-l.entries:
			if batch = append(batch, e); len(batch) < logBatch {
				continue
			}
		case <-tick.C:
		}
		if n := l.dropped.Swap(0); n > 0 {
			log.Printf("statement log: buffer full, %d entries dropped", n)
		}
		if len(batch) > 0 {
			l.write(batch)
			batch = batch[:0]
		}
	}
}

// write inserts a batch in one statement. shortcut: a failed write drops the batch (and logs
// it), so the log has gaps while the database is down, or for the moments a newer gateway runs
// before the control plane has added the quack column; queries are unaffected.
func (l *statementLog) write(batch []logEntry) {
	var at []time.Time
	var user, token, rows []int64
	var name, q, errs, quack []string
	var ms []float64
	var refused []bool
	for _, e := range batch {
		at, user, name, token = append(at, e.at), append(user, e.user), append(name, e.name), append(token, e.token)
		q, rows, ms = append(q, e.sql), append(rows, e.rows), append(ms, e.ms)
		refused, errs, quack = append(refused, e.refused), append(errs, e.errorMsg), append(quack, e.quack)
	}
	_, err := l.pg.Exec(`
		INSERT INTO control.statement_log (at, user_id, username, token_id, sql, rows, duration_ms, refused, error, quack)
		SELECT at, nullif(user_id, 0), username, nullif(token_id, 0), sql, nullif(rows, -1), duration_ms, refused, nullif(error, ''), nullif(quack, '')
		FROM unnest($1::timestamptz[], $2::bigint[], $3::text[], $4::bigint[], $5::text[], $6::bigint[],
		            $7::double precision[], $8::boolean[], $9::text[], $10::text[])
		  AS u(at, user_id, username, token_id, sql, rows, duration_ms, refused, error, quack)`,
		at, user, name, token, q, rows, ms, refused, errs, quack)
	if err != nil {
		log.Printf("statement log: %d entries dropped: %v", len(batch), err)
	}
}

// clip makes s safe to store as PostgreSQL text (valid UTF-8, no NUL) and keeps its first n characters.
func clip(s string, n int) string {
	s = strings.ToValidUTF8(strings.ReplaceAll(s, "\x00", ""), "�")
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	return string([]rune(s)[:n]) + "…"
}
