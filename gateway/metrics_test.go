package main

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestMetrics(t *testing.T) {
	m := newMetrics()
	unary := m.middleware().Unary
	info := &grpc.UnaryServerInfo{FullMethod: "/arrow.flight.protocol.FlightService/GetFlightInfo"}
	for _, err := range []error{nil, nil, status.Error(codes.Unauthenticated, "no token")} {
		unary(context.Background(), nil, info, func(context.Context, any) (any, error) { return nil, err })
	}
	m.call("/arrow.flight.protocol.FlightService/DoGet", status.Error(codes.ResourceExhausted, "busy"))
	m.call("/arrow.flight.protocol.FlightService/DoPut", status.Error(codes.PermissionDenied, "no grant"))
	m.waited(0)
	m.waited(2 * time.Second)
	m.queued(1)
	m.stage("check", 3*time.Millisecond)
	m.stage("statement", 2*time.Second)

	none := func() (*sql.DB, error) { return nil, nil }
	p := newPool([]*quackServer{{uri: "quack:q-0:9494", slots: 2, open: none}, {uri: "quack:q-1:9494", slots: 2, open: none}}, time.Second)
	for range 3 {
		p.acquire(context.Background())
	}
	p.setDown(p.servers[1], true, nil) // its busy slot no longer counts
	p.servers[0].figures = map[string]any{"memory_bytes": int64(1024), "working_bytes": int64(512), "spill_bytes": int64(0), "threads": int64(4)}
	p.servers[1].figures = map[string]any{"error": "unreachable"} // no figures, no lines
	var out strings.Builder
	m.write(&out, p)
	for _, want := range []string{
		`limnos_gateway_calls_total{method="GetFlightInfo",code="OK"} 2`,
		`limnos_gateway_calls_total{method="GetFlightInfo",code="Unauthenticated"} 1`,
		`limnos_gateway_calls_total{method="DoGet",code="ResourceExhausted"} 1`,
		`limnos_gateway_refusals_total{reason="busy"} 1`,
		`limnos_gateway_refusals_total{reason="denied"} 1`,
		`limnos_gateway_refusals_total{reason="unauthenticated"} 1`,
		`limnos_gateway_queue_wait_seconds_bucket{le="0.005"} 1`,
		`limnos_gateway_queue_wait_seconds_bucket{le="1"} 1`,
		`limnos_gateway_queue_wait_seconds_bucket{le="5"} 2`,
		`limnos_gateway_queue_wait_seconds_bucket{le="+Inf"} 2`,
		`limnos_gateway_queue_wait_seconds_sum 2`,
		`limnos_gateway_queue_wait_seconds_count 2`,
		`limnos_gateway_queries_waiting 1`,
		`limnos_gateway_query_slots{state="total"} 2`,
		`limnos_gateway_query_slots{state="free"} 0`,
		`limnos_gateway_quack_up{server="quack:q-0:9494"} 1`,
		`limnos_gateway_quack_up{server="quack:q-1:9494"} 0`,
		`limnos_gateway_stage_seconds_bucket{stage="check",le="0.001"} 0`,
		`limnos_gateway_stage_seconds_bucket{stage="check",le="0.005"} 1`,
		`limnos_gateway_stage_seconds_sum{stage="check"} 0.003`,
		`limnos_gateway_stage_seconds_count{stage="check"} 1`,
		`limnos_gateway_stage_seconds_bucket{stage="statement",le="1"} 0`,
		`limnos_gateway_stage_seconds_bucket{stage="statement",le="5"} 1`,
		`limnos_gateway_stage_seconds_count{stage="session"} 0`,
		`limnos_gateway_quack_running{server="quack:q-0:9494"} 2`,
		`limnos_gateway_quack_memory_bytes{server="quack:q-0:9494"} 1024`,
		`limnos_gateway_quack_working_bytes{server="quack:q-0:9494"} 512`,
		`limnos_gateway_quack_spill_bytes{server="quack:q-0:9494"} 0`,
		`limnos_gateway_quack_threads{server="quack:q-0:9494"} 4`,
	} {
		if !strings.Contains(out.String(), want+"\n") {
			t.Errorf("missing %s in:\n%s", want, out.String())
		}
	}
	if strings.Contains(out.String(), `memory_bytes{server="quack:q-1:9494"}`) {
		t.Error("a server without figures got a memory line")
	}
}

// The pool reports each wait for a slot, including one refused as busy, and how many wait now.
func TestPoolRecordsWaits(t *testing.T) {
	count := func() (n uint64) {
		stats.mu.Lock()
		defer stats.mu.Unlock()
		for _, c := range stats.waits.counts {
			n += c
		}
		return n
	}
	before := count()
	p := newPool([]*quackServer{{uri: "q", slots: 1, open: func() (*sql.DB, error) { return nil, nil }}}, 10*time.Millisecond)
	db, _ := p.acquire(context.Background())
	if _, err := p.acquire(context.Background()); status.Code(err) != codes.ResourceExhausted {
		t.Fatal(err)
	}
	p.release(db)
	if got := count() - before; got != 2 {
		t.Errorf("recorded %d waits, want 2", got)
	}
	stats.mu.Lock()
	defer stats.mu.Unlock()
	if stats.waiting != 0 {
		t.Errorf("waiting = %d after the queue emptied", stats.waiting)
	}
}
