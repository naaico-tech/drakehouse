// Per-user access: personal tokens looked up in the control schema, and every statement
// checked against the caller's data grants from its query plan before it runs.
package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// cacheFor is how long a token's user and grants are reused, so a revoked token, a disabled
// user or a removed grant stops working within this time.
const cacheFor = 30 * time.Second

// grant lets a caller read, or with write also change, one lake schema or one table in it.
type grant struct {
	schema, table string // table "" is the whole schema
	write         bool
}

// principal is who is calling. A break-glass token or a platform admin skips grant checks;
// the Quack server's own lockdown still applies to them. user and token are the user's and the
// personal token's ids, 0 for the break-glass token.
type principal struct {
	name    string
	admin   bool
	grants  []grant
	sources map[string][][2]string // connectors it may read, by lowercased name: the tables picked, or nil for all
	user    int64
	token   int64
	expires time.Time // zero: never
}

type principalKey struct{}

func caller(ctx context.Context) *principal {
	p, _ := ctx.Value(principalKey{}).(*principal)
	return p
}

// may reports whether p may read (or write) path: [catalog, schema] or [catalog, schema, table] in
// the lake, or a connector read ["", connector, schema, table], or ["", connector] when what it
// reads isn't one table (see walk). Connectors are only read. Lake names are case-insensitive, as in
// DuckDB, so grants match that way; a connector's picked tables are PostgreSQL names and match exactly.
func (p *principal) may(path []string, write bool) bool {
	if p.admin {
		return true
	}
	if len(path) > 1 && path[0] == "" {
		tables, ok := p.sources[strings.ToLower(path[1])]
		if write || !ok {
			return false
		}
		if tables == nil {
			return true // the whole connector, as its login sees it
		}
		for _, t := range tables {
			if len(path) == 4 && t[0] == path[2] && t[1] == path[3] {
				return true
			}
		}
		return false
	}
	if len(path) < 2 || len(path) > 3 || !strings.EqualFold(path[0], "lake") {
		return false
	}
	for _, g := range p.grants {
		if strings.EqualFold(g.schema, path[1]) && (g.table == "" || len(path) == 3 && strings.EqualFold(g.table, path[2])) && (g.write || !write) {
			return true
		}
	}
	return false
}

// tokens resolves bearer tokens: the break-glass admin token, or personal tokens created in
// the control plane, read straight from its tables (stored there only as SHA-256 hashes).
type tokens struct {
	admin []byte // "Bearer <ADMIN_TOKEN>"
	pg    *sql.DB
	mu    sync.Mutex
	cache map[[32]byte]cached
	used  map[int64]time.Time // personal tokens used since the last flushUsed, by id
}

type cached struct {
	p     *principal
	err   error // a known token whose user may not run SQL
	until time.Time
}

func (t *tokens) authenticate(ctx context.Context) (context.Context, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	v := md.Get("authorization")
	if len(v) != 1 {
		return nil, status.Error(codes.Unauthenticated, "missing or invalid token")
	}
	if subtle.ConstantTimeCompare([]byte(v[0]), t.admin) == 1 {
		return context.WithValue(ctx, principalKey{}, &principal{name: "break-glass admin", admin: true}), nil
	}
	tok, ok := strings.CutPrefix(v[0], "Bearer ")
	if !ok || tok == "" {
		return nil, status.Error(codes.Unauthenticated, "missing or invalid token")
	}
	p, err := t.lookup(ctx, sha256.Sum256([]byte(tok)))
	if err != nil {
		return nil, err
	}
	t.mu.Lock()
	t.used[p.token] = time.Now()
	t.mu.Unlock()
	return context.WithValue(ctx, principalKey{}, p), nil
}

// flushUsed writes when each token was last used, every interval: one UPDATE for all of them,
// rather than a write per query. shortcut: uses since the last flush are lost if the gateway
// stops, so a token's last use can show up to one interval early.
func (t *tokens) flushUsed(interval time.Duration) {
	for range time.Tick(interval) {
		t.mu.Lock()
		used := t.used
		t.used = map[int64]time.Time{}
		t.mu.Unlock()
		if len(used) == 0 {
			continue
		}
		ids, ats := make([]int64, 0, len(used)), make([]time.Time, 0, len(used))
		for id, at := range used {
			ids, ats = append(ids, id), append(ats, at)
		}
		_, err := t.pg.Exec(`
			UPDATE control.api_tokens t SET last_used_at = u.at
			FROM unnest($1::bigint[], $2::timestamptz[]) AS u(id, at)
			WHERE t.id = u.id AND (t.last_used_at IS NULL OR t.last_used_at < u.at)`, ids, ats)
		if err != nil {
			log.Printf("recording token use failed: %v", err)
		}
	}
}

func (t *tokens) lookup(ctx context.Context, hash [32]byte) (*principal, error) {
	now := time.Now()
	t.mu.Lock()
	c, ok := t.cache[hash]
	t.mu.Unlock()
	if ok && now.Before(c.until) {
		return c.p, c.err
	}
	p, err := t.load(ctx, hash[:])
	if p == nil {
		if err == nil {
			err = status.Error(codes.Unauthenticated, "missing or invalid token")
		}
		return nil, err // unknown tokens and lookup failures aren't cached
	}
	t.mu.Lock()
	for k, e := range t.cache { // only real tokens are cached, so this stays small
		if now.After(e.until) {
			delete(t.cache, k)
		}
	}
	until := now.Add(cacheFor)
	if !p.expires.IsZero() && p.expires.Before(until) {
		until = p.expires // so an expiring token stops on time, not up to cacheFor later
	}
	t.cache[hash] = cached{p, err, until}
	t.mu.Unlock()
	return p, err
}

// load reads a token's user, permissions and grants. It returns nil, nil for an unknown token.
func (t *tokens) load(ctx context.Context, hash []byte) (*principal, error) {
	const user = `
		SELECT t.id, t.expires_at, u.id, u.username,
		       coalesce(bool_or('platform.admin' = ANY (r.permissions)), false),
		       coalesce(bool_or('sql.run' = ANY (r.permissions) OR 'platform.admin' = ANY (r.permissions)), false)
		FROM control.api_tokens t
		JOIN control.users u ON u.id = t.user_id
		LEFT JOIN control.user_roles ur ON ur.user_id = u.id
		LEFT JOIN control.roles r ON r.name = ur.role
		WHERE t.token_hash = $1 AND NOT u.disabled  -- a person's token, or a project's CI token
		GROUP BY t.id, u.id`
	const grants = `
		SELECT DISTINCT g.schema_name, coalesce(g.table_name, ''), g.privilege = 'write'
		FROM control.user_roles ur JOIN control.data_grants g ON g.role = ur.role
		WHERE ur.user_id = $1`
	const sources = `
		SELECT DISTINCT c.name, c.tables::text
		FROM control.user_roles ur JOIN control.connector_grants g ON g.role = ur.role
		JOIN control.connectors c ON c.name = g.connector
		WHERE ur.user_id = $1 AND c.enabled AND c.role = 'source'`
	unavailable := func(err error) error {
		log.Printf("token lookup failed: %v", err)
		return status.Error(codes.Unavailable, "cannot check tokens right now")
	}
	var runSQL bool
	var expires sql.NullTime
	p := &principal{}
	err := t.pg.QueryRowContext(ctx, user, hash).Scan(&p.token, &expires, &p.user, &p.name, &p.admin, &runSQL)
	var pgErr *pgconn.PgError
	if errors.Is(err, sql.ErrNoRows) || errors.As(err, &pgErr) && pgErr.Code == "42P01" {
		// 42P01: no control plane has created its tables yet, so no personal token exists.
		return nil, nil
	}
	if err != nil {
		return nil, unavailable(err)
	}
	p.expires = expires.Time
	if expires.Valid && !time.Now().Before(expires.Time) {
		p.expires = time.Time{} // cached for the usual time, since it won't come back
		return p, status.Error(codes.Unauthenticated, "token has expired")
	}
	if !runSQL {
		return p, status.Errorf(codes.PermissionDenied, "user %s does not have the Run SQL permission", p.name)
	}
	rows, err := t.pg.QueryContext(ctx, grants, p.user)
	if err != nil {
		return nil, unavailable(err)
	}
	defer rows.Close()
	for rows.Next() {
		var g grant
		if err := rows.Scan(&g.schema, &g.table, &g.write); err != nil {
			return nil, unavailable(err)
		}
		p.grants = append(p.grants, g)
	}
	if err := rows.Err(); err != nil {
		return nil, unavailable(err)
	}
	srows, err := t.pg.QueryContext(ctx, sources, p.user)
	if errors.As(err, &pgErr) && pgErr.Code == "42P01" {
		return p, nil // a control plane from before connector grants: there are none
	}
	if err != nil {
		return nil, unavailable(err)
	}
	defer srows.Close()
	p.sources = map[string][][2]string{}
	for srows.Next() {
		var c string
		var picked sql.NullString
		if err := srows.Scan(&c, &picked); err != nil {
			return nil, unavailable(err)
		}
		var tables [][2]string
		if picked.Valid {
			if err := json.Unmarshal([]byte(picked.String), &tables); err != nil {
				return nil, unavailable(err)
			}
			if tables == nil {
				tables = [][2]string{} // picked none: nothing, rather than everything
			}
		}
		p.sources[strings.ToLower(c)] = tables
	}
	if err := srows.Err(); err != nil {
		return nil, unavailable(err)
	}
	return p, nil
}

// middleware authenticates every call and passes the caller on in its context.
func (t *tokens) middleware() flight.ServerMiddleware {
	return flight.ServerMiddleware{
		Unary: func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			ctx, err := t.authenticate(ctx)
			if err != nil {
				return nil, err
			}
			return h(ctx, req)
		},
		Stream: func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
			ctx, err := t.authenticate(ss.Context())
			if err != nil {
				return err
			}
			return h(srv, authedStream{ss, ctx})
		},
	}
}

// authedStream carries the caller to stream handlers such as DoGet.
type authedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s authedStream) Context() context.Context { return s.ctx }

// allow checks q against the caller's grants before it runs on conn. The Quack server plans
// q without running it, inside the transaction q then runs in (see session), so both see the
// same catalog and a view replaced in between can't change what runs. Quack refuses bound
// parameters, so q goes in as a quoted literal. Every statement a client sends reaches Quack
// through allow, so a ticket or prepared statement handle with made-up SQL gains nothing.
//
// It returns the connection q runs on, and a function to call once q is done: conn itself, or
// for a statement that only reads catalog metadata, a private catalog holding just what the
// caller may read (see catalog.go), and what the check found (see verdict).
func allow(ctx context.Context, conn *sql.Conn, q string) (run *sql.Conn, done func(), v verdict, err error) {
	p := caller(ctx)
	if p == nil {
		return nil, nil, v, status.Error(codes.Unauthenticated, "missing or invalid token")
	}
	if p.admin || pinned(conn) && txWord(q) != "" { // a pinned model's BEGIN, COMMIT or ROLLBACK (see pin.go)
		return conn, func() {}, v, nil
	}
	var plan string
	var snap uint64
	key := sha256.Sum256([]byte(q))
	reuse := clean(conn)
	t := time.Now()
	if c, ok := checks.get(key); ok && reuse {
		if err := conn.QueryRowContext(ctx, snapshotSQL).Scan(&snap); err != nil {
			return nil, nil, v, err
		}
		if snap == c.snap {
			stats.stage("check", time.Since(t))
			return conn, func() {}, verdict{readOnly: true, snap: snap, atSnap: true}, p.mayRead(c.reads)
		}
	}
	if err = conn.QueryRowContext(ctx, "SELECT json_serialize_plan("+quote(q)+")::VARCHAR").Scan(&plan); err != nil {
		return nil, nil, v, err
	}
	reads, writes, catalog, err := tablesIn([]byte(plan))
	if err != nil {
		return nil, nil, v, err
	}
	// Only lake reads ask for the snapshot, so connector statements don't depend on the lake's
	// catalog database. Same transaction, so it is the snapshot q was just planned at.
	if reuse && !catalog && len(writes) == 0 && inLake(reads) && conn.QueryRowContext(ctx, snapshotSQL).Scan(&snap) == nil {
		checks.put(key, checked{snap, reads})
		v.snap, v.atSnap = snap, true
	}
	stats.stage("check", time.Since(t))
	if catalog {
		if len(reads)+len(writes) > 0 {
			return nil, nil, v, status.Error(codes.PermissionDenied, "catalog metadata can't be combined with tables in one statement")
		}
		run, done, err = privateCatalog(ctx, conn, p)
		return run, done, verdict{readOnly: true}, err
	}
	for _, w := range writes {
		if !p.may(w, true) {
			return nil, nil, v, status.Errorf(codes.PermissionDenied, "%s has no write grant on %s", p.name, dotted(w))
		}
	}
	if err = p.mayRead(reads); err != nil {
		return nil, nil, v, err
	}
	v.readOnly = len(writes) == 0
	for _, r := range reads {
		if v.readOnly && len(r) == 4 && r[0] == "" { // a connector table (see pushdown.go)
			v.scans = scansIn([]byte(plan))
			break
		}
	}
	return conn, func() {}, v, nil
}

// verdict is what allow found about a statement: readOnly, it writes nothing (false for one that
// isn't checked); snap, when atSnap, the lake snapshot it runs at, known for a read of lake tables
// alone on a default Quack session (see checks), whose result is then the same for any caller.
// scans lists the connector tables a read takes through their views, for pushFilters.
type verdict struct {
	readOnly bool
	snap     uint64
	atSnap   bool
	scans    []scan
}

func (p *principal) mayRead(reads [][]string) error {
	for _, r := range reads {
		if !p.may(r, false) {
			return status.Errorf(codes.PermissionDenied, "%s has no read grant on %s", p.name, dotted(r))
		}
	}
	return nil
}

// snapshotSQL reads the DuckLake snapshot of the transaction it runs in. It stays put when another
// transaction commits, so a statement planned at a snapshot reads the same tables at that snapshot.
const snapshotSQL = "SELECT id FROM lake.current_snapshot()"

// checks remembers what read-only statements over lake tables read, by statement text and the
// snapshot they were planned at, so a repeat at the same snapshot skips json_serialize_plan
// (about 14 ms). Grants are still checked per caller. Connector tables, catalog metadata and
// writes are always planned. Every Quack server attaches the same lake, so snapshot ids agree.
//
// Statement text means the same tables only in a default Quack session: see clean. It also
// assumes a session's transaction holds no uncommitted lake writes when a cacheable read runs;
// true today, as DoPutPreparedStatementUpdate runs one statement template per transaction.
// shortcut: a lake recreated under a running gateway restarts snapshot ids, so restart gateways
// after recreating a lake; add snapshot_time to the key if that ever happens in place.
var checks = keyed[checked]{m: map[[32]byte]checked{}}

// A Quack session belongs to a slot's DuckDB instance, not to one CONNECT: search_path, USE,
// temporary views and macros set there outlive the statement. Checked callers can't set any (SET
// and writes outside the lake are refused), but admins and pins can, so the instances they have
// run on are tainted until reopened, and the conns of checked sessions on clean ones are listed.
var tainted, cleanConns sync.Map

func clean(conn *sql.Conn) bool { _, ok := cleanConns.Load(conn); return ok }

type checked struct {
	snap  uint64
	reads [][]string
}

// keyed is a map by statement hash, bounded at maxKeyed entries.
type keyed[V any] struct {
	mu sync.Mutex
	m  map[[32]byte]V
}

const maxKeyed = 10000

func (c *keyed[V]) get(k [32]byte) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v, ok := c.m[k]
	return v, ok
}

func (c *keyed[V]) put(k [32]byte, v V) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.m) >= maxKeyed { // shortcut: drops everything when full, use an LRU if the hit rate suffers
		clear(c.m)
	}
	c.m[k] = v
}

func inLake(reads [][]string) bool {
	for _, r := range reads {
		if len(r) == 0 || !strings.EqualFold(r[0], "lake") {
			return false
		}
	}
	return true
}

// Operators that touch no data by themselves. Any operator not listed here, in writeOps or
// LOGICAL_GET is refused, so a new DuckDB operator fails closed. CHUNK_GET is left out on
// purpose: DESCRIBE and SHOW compute their rows while planning, from tables the plan doesn't
// name, so walk counts it as a catalog read.
var structural = setOf("LOGICAL_PROJECTION", "LOGICAL_FILTER", "LOGICAL_AGGREGATE_AND_GROUP_BY", "LOGICAL_WINDOW",
	"LOGICAL_UNNEST", "LOGICAL_LIMIT", "LOGICAL_ORDER_BY", "LOGICAL_TOP_N", "LOGICAL_DISTINCT", "LOGICAL_SAMPLE",
	"LOGICAL_PIVOT", "LOGICAL_EXPRESSION_GET", "LOGICAL_DUMMY_SCAN", "LOGICAL_EMPTY_RESULT", "LOGICAL_DELIM_GET",
	"LOGICAL_CTE_REF", "LOGICAL_MATERIALIZED_CTE", "LOGICAL_RECURSIVE_CTE", "LOGICAL_JOIN", "LOGICAL_DELIM_JOIN",
	"LOGICAL_COMPARISON_JOIN", "LOGICAL_ANY_JOIN", "LOGICAL_CROSS_PRODUCT", "LOGICAL_POSITIONAL_JOIN",
	"LOGICAL_ASOF_JOIN", "LOGICAL_DEPENDENT_JOIN", "LOGICAL_UNION", "LOGICAL_EXCEPT", "LOGICAL_INTERSECT")

// Operators that change the catalog or data, and the field naming what they change.
var writeOps = map[string]string{
	"LOGICAL_INSERT": "table_info", "LOGICAL_UPDATE": "table_info", "LOGICAL_DELETE": "table_info",
	"LOGICAL_MERGE_INTO": "table_info", "LOGICAL_CREATE_TABLE": "info", "LOGICAL_CREATE_VIEW": "info",
	"LOGICAL_CREATE_SCHEMA": "info", "LOGICAL_ALTER": "info", "LOGICAL_DROP": "info",
}

// Table functions that read no stored data. Any other scan without a table name is refused.
var harmless = setOf("system.main.range", "system.main.generate_series", "system.main.unnest")

// tablesIn lists what a json_serialize_plan result reads and writes, as qualified name paths,
// and whether it reads catalog metadata. It fails closed: a statement that doesn't plan, more
// than one statement, an operator it doesn't know, a write without a target or a scan without
// a table name is an error.
func tablesIn(plan []byte) (reads, writes [][]string, catalog bool, err error) {
	var root struct {
		Error   bool   `json:"error"`
		Type    string `json:"error_type"`
		Message string `json:"error_message"`
		Plans   []any  `json:"plans"`
	}
	if err := json.Unmarshal(plan, &root); err != nil {
		return nil, nil, false, status.Error(codes.Internal, "unreadable query plan")
	}
	if root.Error {
		switch root.Type {
		case "parser", "binder", "catalog", "conversion", "invalid type", "mismatch type":
			return nil, nil, false, status.Error(codes.InvalidArgument, root.Message)
		case "permission": // the Quack server's lockdown, such as a file read
			return nil, nil, false, status.Error(codes.PermissionDenied, root.Message)
		}
		if root.Message == "PostgresScanSerialize" { // a connector's raw <name>__pg catalog, read directly
			return nil, nil, false, status.Error(codes.PermissionDenied, "statement refused: read a connector "+
				"through its own catalog (pos.public.customers for the connector pos), not its __pg catalog")
		}
		return nil, nil, false, status.Errorf(codes.PermissionDenied, "statement refused: it can't be checked against grants (%s)", root.Message)
	}
	if len(root.Plans) != 1 {
		return nil, nil, false, status.Error(codes.InvalidArgument, "send exactly one statement at a time")
	}
	err = walk(root.Plans[0], &reads, &writes, &catalog)
	return reads, writes, catalog, err
}

func walk(n any, reads, writes *[][]string, catalog *bool) error {
	switch v := n.(type) {
	case map[string]any:
		if t, _ := v["type"].(string); strings.HasPrefix(t, "LOGICAL_") {
			switch {
			case t == "LOGICAL_GET":
				if p := qualified(v["function_data"]); p != nil {
					*reads = append(*reads, p)
				} else if fn := strings.Join(namePath(v["qname"]), "."); fn == "system.main.postgres_query" {
					// A read of a mounted PostgreSQL connector (its views read through this). The path
					// starts with "", which no qualified name has, so it can't be mistaken for one.
					c, sql, err := pushedDown(v)
					if err != nil {
						return err
					}
					if m := oneTable.FindStringSubmatch(sql); m != nil && (m[3] == "" || safePredicate(m[3])) {
						*reads = append(*reads, []string{"", c, unquote(m[1]), unquote(m[2])})
					} else {
						*reads = append(*reads, []string{"", c}) // any other SQL: only a grant on every table allows it
					}
				} else if fn := strings.Join(namePath(v["qname"]), "."); catalogFns[fn] {
					*catalog = true
				} else if !harmless[fn] {
					return status.Errorf(codes.PermissionDenied, "table function %s is not allowed", fn)
				}
			case t == "LOGICAL_CHUNK_GET":
				*catalog = true
			case writeOps[t] != "":
				p := qualified(v[writeOps[t]])
				if p == nil {
					return status.Errorf(codes.PermissionDenied, "%s without a target is not allowed", t)
				}
				*writes = append(*writes, p)
			case !structural[t]:
				return status.Errorf(codes.PermissionDenied, "statements that plan to %s are not allowed", t)
			}
		}
		for _, c := range v { // every field, not only children, so no nested plan is skipped
			if err := walk(c, reads, writes, catalog); err != nil {
				return err
			}
		}
	case []any:
		for _, c := range v {
			if err := walk(c, reads, writes, catalog); err != nil {
				return err
			}
		}
	}
	return nil
}

// oneTable is the SQL of the view the Quack server makes for a connector's table: it reads
// exactly that table, so a grant on only some of the connector's tables can allow it.
// pushFilters adds a WHERE that safePredicate allows, which still reads only that table.
var oneTable = regexp.MustCompile(`^SELECT \* FROM "((?:[^"]|"")+)"\."((?:[^"]|"")+)"(?: WHERE (.+))?$`)

func unquote(ident string) string { return strings.ReplaceAll(ident, `""`, `"`) }

// dotted names a path in an error message.
func dotted(path []string) string { return strings.TrimPrefix(strings.Join(path, "."), ".") }

// pushedDown returns the connector a postgres_query scan reads and the SQL it sends: the Quack
// server attaches connector pos's PostgreSQL as pos__pg. Any other catalog is refused, DuckLake's
// own catalog database among them, as is a scan that may change PostgreSQL (attached read-only as well).
func pushedDown(get map[string]any) (string, string, error) {
	refuse := status.Error(codes.PermissionDenied, "postgres_query is allowed only on a connector you may read")
	params, _ := get["parameters"].([]any)
	if len(params) < 2 {
		return "", "", refuse
	}
	first, _ := params[0].(map[string]any)
	raw, _ := first["value"].(string)
	second, _ := params[1].(map[string]any)
	sql, isText := second["value"].(string)
	c, ok := strings.CutSuffix(strings.ToLower(raw), "__pg")
	if !ok || c == "" || strings.HasPrefix(c, "_") || !isText {
		return "", "", refuse
	}
	named, _ := get["named_parameters"].([]any)
	for _, n := range named {
		kv, _ := n.(map[string]any)
		val, _ := kv["value"].(map[string]any)
		if kv["key"] == "modifies_database" && val["value"] != false {
			return "", "", status.Error(codes.PermissionDenied, "connectors are read-only")
		}
	}
	return c, sql, nil
}

// qualified returns m.qualified_name.path, or nil if there is none.
func qualified(m any) []string {
	o, _ := m.(map[string]any)
	return namePath(o["qualified_name"])
}

// namePath returns m.path. CREATE SCHEMA names its schema as [catalog, schema, ""], so one
// empty last part is dropped; an empty part anywhere else makes the path unusable (nil).
func namePath(m any) []string {
	o, _ := m.(map[string]any)
	raw, _ := o["path"].([]any)
	if n := len(raw); n > 1 && raw[n-1] == "" {
		raw = raw[:n-1]
	}
	var out []string
	for _, x := range raw {
		s, ok := x.(string)
		if !ok || s == "" {
			return nil
		}
		out = append(out, s)
	}
	return out
}

func setOf(xs ...string) map[string]bool {
	m := make(map[string]bool, len(xs))
	for _, x := range xs {
		m[x] = true
	}
	return m
}
