package main

// Prometheus metrics in the text exposition format on their own port (METRICS_ADDR), written by
// hand so the gateway needs no metrics library: Flight SQL calls by method and status, refusals,
// and how long queries wait for a slot.

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow/flight"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Upper bounds, in seconds, of the queue-wait histogram's buckets.
var waitBuckets = []float64{0.005, 0.05, 0.25, 1, 5, 15, 30}

// Upper bounds, in seconds, of the stage histogram's buckets: round trips take milliseconds, scans minutes.
var stageBuckets = []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 30, 120}

// Stages of a statement, timed separately to show where its time goes:
//   - session: CONNECT plus the first statement on a Quack server, once a slot is free
//   - check: planning the statement on the Quack server to check it against grants
//   - first_result: from the call's start until the result schema is ready to stream
//   - statement: from the call's start until it finished, for statements that ran
var stages = []string{"session", "check", "first_result", "statement"}

// hist is a histogram's counts per bucket, then +Inf (not cumulative), and the sum of its values.
type hist struct {
	counts []uint64
	sum    float64
}

func newHist(bounds []float64) *hist { return &hist{counts: make([]uint64, len(bounds)+1)} }

// observe adds s; caller holds the metrics mutex.
func (h *hist) observe(bounds []float64, s float64) {
	h.counts[sort.SearchFloat64s(bounds, s)]++ // the first bucket with s <= its bound
	h.sum += s
}

// write prints h as Prometheus histogram lines; labels is "" or `key="value",`.
func (h *hist) write(w io.Writer, name, labels string, bounds []float64) {
	var n uint64
	for i, le := range bounds {
		n += h.counts[i]
		fmt.Fprintf(w, "%s_bucket{%sle=\"%g\"} %d\n", name, labels, le, n)
	}
	n += h.counts[len(bounds)]
	fmt.Fprintf(w, "%s_bucket{%sle=\"+Inf\"} %d\n", name, labels, n)
	if labels = strings.TrimSuffix(labels, ","); labels != "" {
		labels = "{" + labels + "}"
	}
	fmt.Fprintf(w, "%s_sum%s %g\n%s_count%s %d\n", name, labels, h.sum, name, labels, n)
}

// Refusal reasons, by the status code the gateway refuses a call with.
var refusalReasons = map[codes.Code]string{
	codes.ResourceExhausted: "busy",            // waited QUEUE_TIMEOUT for a query slot
	codes.PermissionDenied:  "denied",          // a statement outside the caller's grants
	codes.Unauthenticated:   "unauthenticated", // a missing or unknown token
}

type metrics struct {
	mu      sync.Mutex
	calls   map[[2]string]uint64 // {method, status code}
	refused map[string]uint64
	waits   *hist
	stages  map[string]*hist
	waiting int
	cache   map[string]uint64 // result cache outcomes (see results.go)
}

func newMetrics() *metrics {
	m := &metrics{calls: map[[2]string]uint64{}, refused: map[string]uint64{}, waits: newHist(waitBuckets), stages: map[string]*hist{},
		cache: map[string]uint64{"hit": 0, "miss": 0, "stored": 0, "too_big": 0, "error": 0}}
	for _, r := range refusalReasons {
		m.refused[r] = 0 // listed from the start, so alerts on them see a zero rather than nothing
	}
	for _, s := range stages {
		m.stages[s] = newHist(stageBuckets)
	}
	return m
}

// stage records how long one stage of a statement took (see stages).
func (m *metrics) stage(name string, d time.Duration) {
	m.mu.Lock()
	m.stages[name].observe(stageBuckets, d.Seconds())
	m.mu.Unlock()
}

var stats = newMetrics()

// cached counts one result cache outcome: hit, miss, stored, too_big or error (Redis).
func (m *metrics) cached(outcome string) {
	m.mu.Lock()
	m.cache[outcome]++
	m.mu.Unlock()
}

func (m *metrics) call(method string, err error) {
	code := status.Code(err)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls[[2]string{path.Base(method), code.String()}]++
	if r, ok := refusalReasons[code]; ok {
		m.refused[r]++
	}
}

// queued counts a query that starts (+1) or stops (-1) waiting for a slot.
func (m *metrics) queued(n int) {
	m.mu.Lock()
	m.waiting += n
	m.mu.Unlock()
}

func (m *metrics) waited(d time.Duration) {
	m.mu.Lock()
	m.waits.observe(waitBuckets, d.Seconds())
	m.mu.Unlock()
}

// middleware counts every call's outcome. It goes first, so it also sees calls the token check refuses.
func (m *metrics) middleware() flight.ServerMiddleware {
	return flight.ServerMiddleware{
		Unary: func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			resp, err := h(ctx, req)
			m.call(info.FullMethod, err)
			return resp, err
		},
		Stream: func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, h grpc.StreamHandler) error {
			err := h(srv, ss)
			m.call(info.FullMethod, err)
			return err
		},
	}
}

func (m *metrics) write(w io.Writer, p *pool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	fmt.Fprint(w, "# HELP limnos_gateway_calls_total Flight SQL calls by method and gRPC status code.\n"+
		"# TYPE limnos_gateway_calls_total counter\n")
	keys := make([][2]string, 0, len(m.calls))
	for k := range m.calls {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i][0]+" "+keys[i][1] < keys[j][0]+" "+keys[j][1] })
	for _, k := range keys {
		fmt.Fprintf(w, "limnos_gateway_calls_total{method=%q,code=%q} %d\n", k[0], k[1], m.calls[k])
	}

	fmt.Fprint(w, "# HELP limnos_gateway_refusals_total Calls refused: busy (no query slot in time), denied (no grant), unauthenticated.\n"+
		"# TYPE limnos_gateway_refusals_total counter\n")
	reasons := make([]string, 0, len(m.refused))
	for r := range m.refused {
		reasons = append(reasons, r)
	}
	sort.Strings(reasons)
	for _, r := range reasons {
		fmt.Fprintf(w, "limnos_gateway_refusals_total{reason=%q} %d\n", r, m.refused[r])
	}

	fmt.Fprint(w, "# HELP limnos_gateway_result_cache_total Result cache outcomes for statements sent with x-limnos-cache.\n"+
		"# TYPE limnos_gateway_result_cache_total counter\n")
	for _, o := range []string{"error", "hit", "miss", "stored", "too_big"} {
		fmt.Fprintf(w, "limnos_gateway_result_cache_total{outcome=%q} %d\n", o, m.cache[o])
	}

	fmt.Fprint(w, "# HELP limnos_gateway_queue_wait_seconds Time queries waited for a query slot, including those refused as busy.\n"+
		"# TYPE limnos_gateway_queue_wait_seconds histogram\n")
	m.waits.write(w, "limnos_gateway_queue_wait_seconds", "", waitBuckets)

	fmt.Fprint(w, "# HELP limnos_gateway_stage_seconds Time spent in each stage of a statement: session (CONNECT and first round trip), "+
		"check (planning for grants), first_result (call start to result schema), statement (call start to end, statements that ran).\n"+
		"# TYPE limnos_gateway_stage_seconds histogram\n")
	for _, s := range stages {
		m.stages[s].write(w, "limnos_gateway_stage_seconds", fmt.Sprintf("stage=%q,", s), stageBuckets)
	}

	fmt.Fprintf(w, "# HELP limnos_gateway_queries_waiting Queries waiting for a query slot now.\n"+
		"# TYPE limnos_gateway_queries_waiting gauge\nlimnos_gateway_queries_waiting %d\n", m.waiting)
	total, free := p.counts()
	fmt.Fprintf(w, "# HELP limnos_gateway_query_slots Query slots on Quack servers in rotation (MAX_CONCURRENT_QUERIES each) and how many are free now.\n"+
		"# TYPE limnos_gateway_query_slots gauge\n"+
		"limnos_gateway_query_slots{state=\"total\"} %d\nlimnos_gateway_query_slots{state=\"free\"} %d\n", total, free)
	fmt.Fprint(w, "# HELP limnos_gateway_quack_up Whether each Quack server is in rotation (1) or can't be reached (0).\n"+
		"# TYPE limnos_gateway_quack_up gauge\n")
	for _, srv := range p.status() {
		up := 0
		if srv["up"].(bool) {
			up = 1
		}
		fmt.Fprintf(w, "limnos_gateway_quack_up{server=%q} %d\n", srv["uri"], up)
	}
	fmt.Fprint(w, "# HELP limnos_gateway_models_pinned dbt models pinned to each Quack server now (see pin.go).\n"+
		"# TYPE limnos_gateway_models_pinned gauge\n")
	for _, srv := range p.status() {
		fmt.Fprintf(w, "limnos_gateway_models_pinned{server=%q} %d\n", srv["uri"], srv["pinned"])
	}
	fmt.Fprint(w, "# HELP limnos_gateway_models_total dbt models pinned to each Quack server since the gateway started.\n"+
		"# TYPE limnos_gateway_models_total counter\n")
	for _, srv := range p.status() {
		fmt.Fprintf(w, "limnos_gateway_models_total{server=%q} %d\n", srv["uri"], srv["models"])
	}
	fmt.Fprint(w, "# HELP limnos_gateway_quack_running Statements running on each Quack server's slots now.\n"+
		"# TYPE limnos_gateway_quack_running gauge\n")
	for _, srv := range p.status() {
		fmt.Fprintf(w, "limnos_gateway_quack_running{server=%q} %d\n", srv["uri"], srv["running"])
	}
	// From the last check (every liveEvery); a server that hasn't answered one yet has no figures.
	for _, f := range []struct{ key, name, help string }{
		{"memory_bytes", "limnos_gateway_quack_memory_bytes", "Memory DuckDB uses on each Quack server, at its last check."},
		{"working_bytes", "limnos_gateway_quack_working_bytes", "Memory running statements use on each Quack server, without DuckDB's file and metadata caches, at its last check."},
		{"spill_bytes", "limnos_gateway_quack_spill_bytes", "Temporary storage (spill) DuckDB uses on each Quack server, at its last check."},
		{"threads", "limnos_gateway_quack_threads", "DuckDB threads setting of each Quack server, at its last check."},
	} {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n", f.name, f.help, f.name)
		for _, srv := range p.status() {
			if fig, _ := srv["figures"].(map[string]any); fig != nil {
				if v, ok := fig[f.key].(int64); ok {
					fmt.Fprintf(w, "%s{server=%q} %d\n", f.name, srv["uri"], v)
				}
			}
		}
	}
}

// serveMetrics serves /metrics and /ready on addr until the process exits.
func serveMetrics(addr string, p *pool) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		stats.write(w, p)
	})
	// For readiness probes: 503 while the Quack server can't be reached, so clients go to other gateways.
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		if !p.ready() {
			http.Error(w, "the Quack server can't be reached", http.StatusServiceUnavailable)
		}
	})
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	return srv.ListenAndServe()
}
