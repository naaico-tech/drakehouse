package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// planner returns allow bound to an embedded DuckDB shaped like a Quack server: a catalog
// attached as lake, a view that reads across schemas, and a token table outside the lake.
// Native tables plan as seq_scan with the same function_data.qualified_name as ducklake_scan.
func planner(t *testing.T) func(p *principal, q string) error {
	t.Helper()
	db := openDuckDB(t)
	for _, q := range []string{
		"ATTACH ':memory:' AS lake", "CREATE MACRO lake.current_snapshot() AS TABLE SELECT 1::UBIGINT AS id",
		"CREATE SCHEMA lake.sales", "CREATE SCHEMA lake.crm", "CREATE SCHEMA lake.stage",
		"CREATE TABLE lake.sales.orders (id INT, customer INT, amount INT)",
		"CREATE TABLE lake.crm.customers (id INT, name VARCHAR)",
		"CREATE TABLE lake.crm.regions (id INT, name VARCHAR)",
		"CREATE TABLE lake.stage.daily (customer INT, amount INT)",
		"CREATE VIEW lake.sales.with_names AS SELECT o.*, c.name FROM lake.sales.orders o JOIN lake.crm.customers c ON c.id = o.customer",
		"CREATE TABLE tokens (t VARCHAR)",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	cleanConns.Store(conn, true)
	return func(p *principal, q string) error {
		_, done, _, err := allow(context.WithValue(context.Background(), principalKey{}, p), conn, q)
		if err == nil {
			done()
		}
		return err
	}
}

// catalogRows runs q as p the way the gateway does: on the connection allow returns.
func catalogRows(t *testing.T, conn *sql.Conn, p *principal, q string) ([]string, error) {
	t.Helper()
	ctx := context.WithValue(context.Background(), principalKey{}, p)
	run, done, _, err := allow(ctx, conn, q)
	if err != nil {
		return nil, err
	}
	defer done()
	rows, err := run.QueryContext(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, _ := rows.Columns()
	var out []string
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		parts := make([]string, len(vals))
		for i, v := range vals {
			parts[i] = fmt.Sprint(v)
		}
		out = append(out, strings.Join(parts, "|"))
	}
	return out, rows.Err()
}

func TestAllow(t *testing.T) {
	check := planner(t)
	reader := &principal{name: "reader", grants: []grant{{schema: "sales"}, {schema: "crm", table: "regions"}}}
	writer := &principal{name: "writer", grants: []grant{{schema: "sales"}, {schema: "stage", write: true}, {schema: "crm", table: "regions", write: true}}}
	type tc struct {
		p    *principal
		q    string
		want codes.Code
	}
	cases := []tc{
		// granted reads, and statements that read nothing stored
		{reader, "SELECT * FROM lake.sales.orders", codes.OK},
		{reader, "select count(*) from LAKE.SALES.ORDERS", codes.OK},
		{reader, "WITH big AS (SELECT * FROM lake.sales.orders WHERE amount > 10) SELECT * FROM big", codes.OK},
		{reader, "SELECT * FROM lake.sales.orders o JOIN lake.crm.regions r ON r.id = o.customer", codes.OK},
		{reader, "SELECT * FROM lake.sales.orders WHERE customer IN (SELECT id FROM lake.crm.regions)", codes.OK},
		{reader, "SELECT 42", codes.OK},
		{reader, "SELECT * FROM range(3)", codes.OK},
		{reader, "SELECT * FROM generate_series(1, 3)", codes.OK},
		{reader, "SELECT * FROM unnest([1, 2])", codes.OK},
		{reader, "SELECT * FROM (VALUES (1), (2)) v(x)", codes.OK},
		{reader, "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM r", codes.OK},
		{reader, "SELECT * FROM (\nSELECT * FROM lake.sales.orders\n) LIMIT 0", codes.OK},
		// reads outside the grants, however they are spelled
		{reader, "SELECT * FROM lake.crm.customers", codes.PermissionDenied},
		{reader, "WITH c AS (SELECT * FROM lake.crm.customers) SELECT * FROM c", codes.PermissionDenied},
		{reader, "WITH c AS MATERIALIZED (SELECT * FROM lake.crm.customers) SELECT * FROM c, c d", codes.PermissionDenied},
		{reader, "SELECT * FROM lake.sales.orders o JOIN lake.crm.customers c ON c.id = o.customer", codes.PermissionDenied},
		{reader, "SELECT * FROM lake.sales.orders WHERE customer IN (SELECT id FROM lake.crm.customers)", codes.PermissionDenied},
		{reader, "SELECT (SELECT max(name) FROM lake.crm.customers)", codes.PermissionDenied},
		{reader, "SELECT * FROM lake.sales.with_names", codes.PermissionDenied}, // a view in a granted schema over an ungranted one
		{reader, "SELECT * FROM query_table('lake.crm.customers')", codes.PermissionDenied},
		{reader, "SELECT * FROM tokens", codes.PermissionDenied},
		{reader, "SELECT * FROM memory.main.tokens", codes.PermissionDenied},
		// catalog metadata runs on a private catalog (see TestCatalog), unless mixed with tables
		{reader, "SELECT * FROM duckdb_tables()", codes.OK},
		{reader, "SELECT * FROM information_schema.tables", codes.OK},
		{reader, "SHOW ALL TABLES", codes.OK},
		{reader, "DESCRIBE lake.sales.orders", codes.OK},
		{reader, "SELECT * FROM (\nDESCRIBE lake.sales.orders\n) LIMIT 0", codes.OK},
		{reader, "SELECT * FROM duckdb_tables() t JOIN lake.sales.orders o ON true", codes.PermissionDenied},
		{reader, "CREATE TABLE lake.sales.t AS SELECT * FROM duckdb_columns()", codes.PermissionDenied},
		{reader, "SELECT * FROM duckdb_settings()", codes.PermissionDenied},
		{reader, "SELECT * FROM duckdb_secrets()", codes.PermissionDenied},
		{reader, "SELECT * FROM duckdb_extensions()", codes.PermissionDenied},
		{reader, "SELECT * FROM read_csv('/etc/passwd')", codes.PermissionDenied},
		// writes need a write grant
		{reader, "INSERT INTO lake.sales.orders VALUES (1, 1, 1)", codes.PermissionDenied},
		{reader, "UPDATE lake.sales.orders SET amount = 0", codes.PermissionDenied},
		{reader, "DELETE FROM lake.sales.orders", codes.PermissionDenied},
		{reader, "CREATE TABLE lake.sales.copy AS SELECT * FROM lake.sales.orders", codes.PermissionDenied},
		{reader, "DROP TABLE lake.sales.orders", codes.PermissionDenied},
		{reader, "ALTER TABLE lake.sales.orders ADD COLUMN x INT", codes.PermissionDenied},
		{reader, "INSERT INTO tokens VALUES ('mine')", codes.PermissionDenied},
		// statements that aren't reads or lake writes
		{reader, "SET threads = 1", codes.PermissionDenied},
		{reader, "BEGIN TRANSACTION", codes.PermissionDenied},
		{reader, "ATTACH ':memory:' AS other", codes.PermissionDenied},
		{reader, "CREATE MACRO m(x) AS x + 1", codes.PermissionDenied},
		{reader, "CREATE TEMP TABLE t AS SELECT 1", codes.PermissionDenied},
		{reader, "EXPLAIN SELECT 1", codes.PermissionDenied},
		{reader, "COPY (SELECT 1) TO '/tmp/out.csv'", codes.PermissionDenied},
		{reader, "SELECT 1; SELECT 2", codes.InvalidArgument},
		{reader, "SELECT 1; DROP TABLE lake.sales.orders", codes.InvalidArgument},
		{reader, "", codes.InvalidArgument},
		{reader, "SELEC 1", codes.InvalidArgument},
		{reader, "SELECT * FROM lake.sales.nope", codes.InvalidArgument},
		// a writer, within and outside their grants
		{writer, "CREATE TABLE lake.stage.copy AS SELECT * FROM lake.sales.orders", codes.OK},
		{writer, "INSERT INTO lake.stage.daily SELECT customer, sum(amount) FROM lake.sales.orders GROUP BY 1", codes.OK},
		{writer, "UPDATE lake.stage.daily SET amount = 0 WHERE customer IN (SELECT id FROM lake.crm.regions)", codes.OK},
		{writer, "DELETE FROM lake.stage.daily", codes.OK},
		{writer, "MERGE INTO lake.stage.daily d USING lake.sales.orders o ON d.customer = o.customer WHEN MATCHED THEN DELETE", codes.OK},
		{writer, "ALTER TABLE lake.stage.daily ADD COLUMN note VARCHAR", codes.OK},
		{writer, "DROP TABLE lake.stage.daily", codes.OK},
		{writer, "CREATE VIEW lake.stage.v AS SELECT * FROM lake.crm.customers", codes.OK}, // reading it is checked per reader
		{writer, "CREATE SCHEMA IF NOT EXISTS lake.stage", codes.OK},
		{writer, "INSERT INTO lake.crm.regions VALUES (1, 'north')", codes.OK}, // a table-level write grant
		{writer, "INSERT INTO lake.stage.daily SELECT id, 0 FROM lake.crm.customers", codes.PermissionDenied},
		{writer, "INSERT INTO lake.sales.orders VALUES (1, 1, 1)", codes.PermissionDenied},
		{writer, "DROP SCHEMA lake.crm CASCADE", codes.PermissionDenied}, // a table grant doesn't cover its schema
		{writer, "CREATE SCHEMA lake.other", codes.PermissionDenied},
		{writer, "DROP TABLE lake.crm.customers", codes.PermissionDenied},
		// the break-glass token and platform admins aren't checked
		{&principal{admin: true}, "SELECT * FROM tokens", codes.OK},
		{nil, "SELECT 1", codes.Unauthenticated},
	}
	for _, c := range cases {
		err := check(c.p, c.q)
		if status.Code(err) != c.want {
			who := "nil"
			if c.p != nil {
				who = c.p.name
			}
			t.Errorf("%s: %q: got %v, want %v", who, c.q, err, c.want)
		}
	}
}

// TestCatalog checks what catalog metadata shows a caller: only the lake schemas, tables, views
// and columns it may read, however it asks, and nothing of the server's own tables.
func TestCatalog(t *testing.T) {
	db := openDuckDB(t)
	for _, q := range []string{
		"ATTACH ':memory:' AS lake", "CREATE MACRO lake.current_snapshot() AS TABLE SELECT 1::UBIGINT AS id",
		"CREATE SCHEMA lake.sales", "CREATE SCHEMA lake.crm", "CREATE SCHEMA lake.stage", `CREATE SCHEMA lake."Odd ""name"""`,
		"CREATE TABLE lake.sales.orders (id INT, amount DECIMAL(18, 3), tags VARCHAR[], meta STRUCT(a INT, \"b c\" VARCHAR))",
		"CREATE TABLE lake.crm.customers (id INT, name VARCHAR)",
		"CREATE TABLE lake.crm.regions (id INT, name VARCHAR)",
		`CREATE TABLE lake."Odd ""name"""."t ""x""" (y INT)`,
		"CREATE VIEW lake.sales.with_names AS SELECT o.id, c.name FROM lake.sales.orders o JOIN lake.crm.customers c ON c.id = o.id",
		"CREATE TABLE tokens (t VARCHAR)",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	reader := &principal{name: "reader", grants: []grant{{schema: "sales"}, {schema: "crm", table: "regions"}, {schema: "stage"}, {schema: `Odd "name"`}}}
	nobody := &principal{name: "nobody"}
	cases := []struct {
		p    *principal
		q    string
		want []string
	}{
		{reader, "SELECT schema_name || '.' || table_name FROM duckdb_tables() ORDER BY 1",
			[]string{`Odd "name".t "x"`, "crm.regions", "sales.orders"}},
		{reader, "SELECT table_schema || '.' || table_name || ' ' || table_type FROM information_schema.tables ORDER BY 1",
			[]string{`Odd "name".t "x" BASE TABLE`, "crm.regions BASE TABLE", "sales.orders BASE TABLE", "sales.with_names VIEW"}},
		{reader, "SELECT schema_name FROM information_schema.schemata WHERE catalog_name = 'lake' ORDER BY 1",
			[]string{`Odd "name"`, "crm", "main", "sales", "stage"}},
		{reader, "SELECT database, schema, name FROM (SHOW ALL TABLES) ORDER BY 2, 3",
			[]string{`lake|Odd "name"|t "x"`, "lake|crm|regions", "lake|sales|orders", "lake|sales|with_names"}},
		{reader, "SELECT column_name || ' ' || column_type FROM (DESCRIBE lake.sales.orders)",
			[]string{"id INTEGER", "amount DECIMAL(18,3)", "tags VARCHAR[]", `meta STRUCT(a INTEGER, "b c" VARCHAR)`}},
		{reader, "DESCRIBE lake.sales.with_names", []string{"id|INTEGER|YES|<nil>|<nil>|<nil>", "name|VARCHAR|YES|<nil>|<nil>|<nil>"}},
		{reader, "SELECT name FROM pragma_table_info('lake.crm.regions')", []string{"id", "name"}},
		{reader, "SELECT count(*) FROM duckdb_columns() WHERE table_name IN ('customers', 'tokens')", []string{"0"}},
		{reader, "SELECT count(*) FROM duckdb_databases() WHERE database_name NOT IN ('lake', 'memory', 'system', 'temp')", []string{"0"}},
		{nobody, "SELECT count(*) FROM duckdb_tables()", []string{"0"}},
		{nobody, "SELECT schema_name FROM duckdb_schemas() WHERE database_name = 'lake'", []string{"main"}},
	}
	for _, c := range cases {
		got, err := catalogRows(t, conn, c.p, c.q)
		if err != nil || !slices.Equal(got, c.want) {
			t.Errorf("%s: %q: got %q (%v), want %q", c.p.name, c.q, got, err, c.want)
		}
	}
	// A table the caller may not read is missing, so describing it is an error, not an empty answer.
	for _, q := range []string{"DESCRIBE lake.crm.customers", "SELECT * FROM pragma_table_info('lake.crm.customers')"} {
		if _, err := catalogRows(t, conn, reader, q); err == nil {
			t.Errorf("%q: got no error", q)
		}
	}
	// The caller's SQL runs on the private catalog, so it must offer no files, extensions or settings.
	local, done, err := privateCatalog(context.Background(), conn, reader)
	if err != nil {
		t.Fatal(err)
	}
	defer done()
	for _, q := range []string{"SELECT * FROM read_csv('/etc/hostname')", "SET enable_external_access = true",
		"ATTACH '/tmp/other.db' AS other", "LOAD httpfs", "COPY (SELECT 1) TO '/tmp/out.csv'"} {
		if _, err := local.ExecContext(context.Background(), q); err == nil {
			t.Errorf("private catalog: %q ran", q)
		}
	}
}

// TestCheckCache checks that a repeat of a lake read at the same snapshot reuses the tables found
// by planning it, still checked per caller, and that a new snapshot plans it again.
func TestCheckCache(t *testing.T) {
	db := openDuckDB(t)
	for _, q := range []string{
		"ATTACH ':memory:' AS lake", "CREATE MACRO lake.current_snapshot() AS TABLE SELECT 1::UBIGINT AS id",
		"CREATE SCHEMA lake.sales", "CREATE SCHEMA lake.crm",
		"CREATE TABLE lake.sales.orders (id INT)", "CREATE TABLE lake.crm.customers (id INT)",
		"CREATE VIEW lake.sales.v AS SELECT * FROM lake.sales.orders",
		"CREATE TABLE tokens (t VARCHAR)",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	cleanConns.Store(conn, true)
	defer cleanConns.Delete(conn)
	exec := func(q string) {
		if _, err := conn.ExecContext(context.Background(), q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	reader := &principal{name: "reader", grants: []grant{{schema: "sales"}}}
	nobody := &principal{name: "nobody"}
	check := func(p *principal, q string, want codes.Code) {
		t.Helper()
		_, done, _, err := allow(context.WithValue(context.Background(), principalKey{}, p), conn, q)
		if err == nil {
			done()
		}
		if status.Code(err) != want {
			t.Errorf("%s, %q: got %v, want %v", p.name, q, err, want)
		}
	}
	const q = "SELECT * FROM lake.sales.v"
	check(reader, q, codes.OK)
	check(nobody, q, codes.PermissionDenied) // a hit is still checked against the caller's grants
	if _, ok := checks.get(sha256.Sum256([]byte(q))); !ok {
		t.Fatal("a lake read was not cached")
	}
	// allow says whether the statement writes nothing, on a hit as on a miss (see DoGetStatement).
	writer := &principal{name: "writer", grants: []grant{{schema: "sales", write: true}}}
	for _, c := range []struct {
		p    *principal
		q    string
		want bool
	}{{reader, q, true}, {reader, "SELECT * FROM lake.sales.orders", true}, {writer, "INSERT INTO lake.sales.orders VALUES (1)", false}} {
		_, done, v, err := allow(context.WithValue(context.Background(), principalKey{}, c.p), conn, c.q)
		if ro := v.readOnly; err != nil || ro != c.want {
			t.Errorf("%q: readOnly %v, %v; want %v", c.q, v.readOnly, err, c.want)
		} else {
			done()
		}
	}

	// The view now reads an ungranted table. At the same snapshot the cached tables are used (in
	// DuckLake replacing it makes a new snapshot); at the next snapshot it is planned again.
	exec("CREATE OR REPLACE VIEW lake.sales.v AS SELECT * FROM lake.crm.customers")
	check(reader, q, codes.OK)
	exec("CREATE OR REPLACE MACRO lake.current_snapshot() AS TABLE SELECT 2::UBIGINT AS id")
	check(reader, q, codes.PermissionDenied)

	// A session an admin or a pin has used may resolve names differently: the cache isn't used.
	exec("CREATE OR REPLACE VIEW lake.sales.v AS SELECT * FROM lake.sales.orders")
	exec("CREATE OR REPLACE MACRO lake.current_snapshot() AS TABLE SELECT 3::UBIGINT AS id")
	check(reader, q, codes.OK) // cached at snapshot 3
	exec("CREATE OR REPLACE VIEW lake.sales.v AS SELECT * FROM lake.crm.customers")
	check(reader, q, codes.OK) // a hit
	cleanConns.Delete(conn)
	check(reader, q, codes.PermissionDenied)
	cleanConns.Store(conn, true)

	// Statements that read outside the lake, read catalog metadata or write are never cached.
	for _, q := range []string{"SELECT * FROM tokens", "SELECT * FROM duckdb_tables()", "INSERT INTO lake.sales.orders VALUES (1)"} {
		_, _, _, _ = allow(context.WithValue(context.Background(), principalKey{}, reader), conn, q)
		if _, ok := checks.get(sha256.Sum256([]byte(q))); ok {
			t.Errorf("%q was cached", q)
		}
	}
}

func TestTablesInFailsClosed(t *testing.T) {
	scan := func(fd string) string {
		return `{"type":"LOGICAL_GET","qname":{"path":["system","main","ducklake_scan"]},"function_data":` + fd + `}`
	}
	ok := func(plan string) string { return `{"error":false,"plans":[` + plan + `]}` }
	cases := []struct {
		name, plan string
		want       codes.Code
		reads      int
	}{
		{"a DuckLake read", ok(scan(`{"qualified_name":{"path":["lake","s","t"]}}`)), codes.OK, 1},
		{"a scan without a table name", ok(scan(`{"table_name":"t"}`)), codes.PermissionDenied, 0},
		{"a scan with an empty name part", ok(scan(`{"qualified_name":{"path":["lake","","t"]}}`)), codes.PermissionDenied, 0},
		{"a schema-level write", ok(`{"type":"LOGICAL_CREATE_SCHEMA","info":{"qualified_name":{"path":["lake","s",""]}}}`), codes.OK, 0},
		{"a table function that isn't listed", ok(`{"type":"LOGICAL_GET","qname":{"path":["system","main","ducklake_snapshots"]}}`), codes.PermissionDenied, 0},
		{"a catalog function elsewhere than system", ok(`{"type":"LOGICAL_GET","qname":{"path":["lake","main","duckdb_tables"]}}`), codes.PermissionDenied, 0},
		{"a listed name in another schema", ok(`{"type":"LOGICAL_GET","qname":{"path":["memory","main","range"]}}`), codes.PermissionDenied, 0},
		{"a write without a target", ok(`{"type":"LOGICAL_INSERT","children":[]}`), codes.PermissionDenied, 0},
		{"an operator it doesn't know", ok(`{"type":"LOGICAL_SOMETHING_NEW","children":[]}`), codes.PermissionDenied, 0},
		{"a scan hidden outside children", ok(`{"type":"LOGICAL_PROJECTION","expressions":[{"subplan":` + scan(`{"qualified_name":{"path":["lake","x","y"]}}`) + `}]}`), codes.OK, 1},
		{"no statement", ok(""), codes.InvalidArgument, 0},
		{"two statements", `{"error":false,"plans":[{"type":"LOGICAL_DUMMY_SCAN"},{"type":"LOGICAL_DUMMY_SCAN"}]}`, codes.InvalidArgument, 0},
		{"a planning error it can't classify", `{"error":true,"error_type":"not implemented","error_message":"PostgresScanSerialize"}`, codes.PermissionDenied, 0},
		{"a pushed-down connector read", ok(`{"type":"LOGICAL_GET","qname":{"path":["system","main","postgres_query"]},"parameters":[{"value":"pos__pg"},{"value":"SELECT 1"}],"named_parameters":[{"key":"modifies_database","value":{"value":false}}]}`), codes.OK, 1},
		{"a pushed-down write", ok(`{"type":"LOGICAL_GET","qname":{"path":["system","main","postgres_query"]},"parameters":[{"value":"pos__pg"},{"value":"DELETE"}],"named_parameters":[{"key":"modifies_database","value":{"value":true}}]}`), codes.PermissionDenied, 0},
		{"postgres_query on DuckLake's catalog database", ok(`{"type":"LOGICAL_GET","qname":{"path":["system","main","postgres_query"]},"parameters":[{"value":"__ducklake_metadata_lake"},{"value":"SELECT 1"}]}`), codes.PermissionDenied, 0},
		{"postgres_query on a catalog that isn't a connector's", ok(`{"type":"LOGICAL_GET","qname":{"path":["system","main","postgres_query"]},"parameters":[{"value":"pos"},{"value":"SELECT 1"}]}`), codes.PermissionDenied, 0},
		{"postgres_query without a catalog", ok(`{"type":"LOGICAL_GET","qname":{"path":["system","main","postgres_query"]}}`), codes.PermissionDenied, 0},
		{"postgres_query without SQL", ok(`{"type":"LOGICAL_GET","qname":{"path":["system","main","postgres_query"]},"parameters":[{"value":"pos__pg"}]}`), codes.PermissionDenied, 0},
		{"a lockdown refusal", `{"error":true,"error_type":"permission","error_message":"file system operations are disabled"}`, codes.PermissionDenied, 0},
		{"a syntax error", `{"error":true,"error_type":"parser","error_message":"syntax error"}`, codes.InvalidArgument, 0},
		{"not JSON", `garbage`, codes.Internal, 0},
	}
	for _, c := range cases {
		reads, _, _, err := tablesIn([]byte(c.plan))
		if status.Code(err) != c.want || len(reads) != c.reads {
			t.Errorf("%s: got %v with reads %v, want %v with %d", c.name, err, reads, c.want, c.reads)
		}
	}
}

// TestConnectorReads checks what a postgres_query scan counts as reading: one table for the SQL of
// the Quack server's views, the whole connector for anything else.
func TestConnectorReads(t *testing.T) {
	pq := func(sql string) string {
		b, _ := json.Marshal(sql)
		return `{"error":false,"plans":[{"type":"LOGICAL_GET","qname":{"path":["system","main","postgres_query"]},` +
			`"parameters":[{"value":"POS__pg"},{"value":` + string(b) + `}]}]}`
	}
	cases := []struct{ sql, want string }{
		{`SELECT * FROM "public"."orders"`, "|pos|public|orders"},
		{`SELECT * FROM "we""ird"."a.b"`, `|pos|we"ird|a.b`},
		{`SELECT * FROM "public"."orders" WHERE true`, "|pos"},
		{`SELECT * FROM "public"."orders"; SELECT * FROM "hr"."pay"`, "|pos"},
		{`SELECT * FROM "public"."orders", "hr"."pay"`, "|pos"},
		{`SELECT * FROM public.orders`, "|pos"},
		{`select * from "public"."orders"`, "|pos"},
		{`SELECT * FROM "public"."orders"` + "\n", "|pos"},
	}
	for _, c := range cases {
		reads, _, _, err := tablesIn([]byte(pq(c.sql)))
		if err != nil || len(reads) != 1 || strings.Join(reads[0], "|") != c.want {
			t.Errorf("%q: got %v, %v; want %s", c.sql, reads, err, c.want)
		}
	}
}

func TestMay(t *testing.T) {
	p := &principal{grants: []grant{{schema: "Sales"}, {schema: "crm", table: "regions", write: true}}, sources: map[string][][2]string{
		"pos": nil, "erp": {{"public", "orders"}, {"Sales", "Big Deals"}}, "hr": {}}}
	cases := []struct {
		path  []string
		write bool
		want  bool
	}{
		{[]string{"lake", "sales", "orders"}, false, true},
		{[]string{"LAKE", "SALES", "orders"}, false, true},
		{[]string{"lake", "sales"}, false, true},
		{[]string{"lake", "sales", "orders"}, true, false},
		{[]string{"lake", "crm", "regions"}, true, true},
		{[]string{"lake", "crm", "customers"}, false, false},
		{[]string{"lake", "crm"}, true, false},
		{[]string{"memory", "sales", "orders"}, false, false},
		{[]string{"sales", "orders"}, false, false},
		{[]string{"lake", "sales", "orders", "x"}, false, false},
		{[]string{"", "POS"}, false, true},
		{[]string{"", "pos", "public", "anything"}, false, true},
		{[]string{"", "pos"}, true, false},
		{[]string{"", "erp", "public", "orders"}, false, true},
		{[]string{"", "ERP", "Sales", "Big Deals"}, false, true},
		{[]string{"", "erp", "sales", "big deals"}, false, false}, // PostgreSQL names: exact
		{[]string{"", "erp", "public", "customers"}, false, false},
		{[]string{"", "erp"}, false, false}, // arbitrary SQL needs every table
		{[]string{"", "erp", "public", "orders"}, true, false},
		{[]string{"", "hr", "public", "pay"}, false, false},
		{[]string{"", "hr"}, false, false},
		{[]string{"", "crm"}, false, false},
		{[]string{"pos", "public", "anything"}, false, false}, // a qualified name, not a connector read
		{[]string{"pos"}, false, false},
		{[]string{"lake"}, false, false},
		{[]string{""}, false, false},
	}
	for _, c := range cases {
		if got := p.may(c.path, c.write); got != c.want {
			t.Errorf("may(%v, write=%v) = %v, want %v", c.path, c.write, got, c.want)
		}
	}
}

func TestAuthenticate(t *testing.T) {
	cachedUser := &principal{name: "ana", token: 7}
	auth := &tokens{admin: []byte("Bearer secret"), used: map[int64]time.Time{}, cache: map[[32]byte]cached{ // no database: these never reach it
		sha256.Sum256([]byte("dh_known")):   {p: cachedUser, until: time.Now().Add(time.Minute)},
		sha256.Sum256([]byte("dh_expired")): {p: &principal{name: "ana", token: 8}, err: status.Error(codes.Unauthenticated, "token has expired"), until: time.Now().Add(time.Minute)},
	}}
	with := func(vs ...string) context.Context {
		md := metadata.MD{}
		for _, v := range vs {
			md.Append("authorization", v)
		}
		return metadata.NewIncomingContext(context.Background(), md)
	}
	if ctx, err := auth.authenticate(with("Bearer secret")); err != nil || !caller(ctx).admin {
		t.Fatalf("break-glass token: %v", err)
	}
	if ctx, err := auth.authenticate(with("Bearer dh_known")); err != nil || caller(ctx) != cachedUser {
		t.Fatalf("cached personal token: %v", err)
	}
	if _, err := auth.authenticate(with("Bearer dh_expired")); status.Code(err) != codes.Unauthenticated {
		t.Errorf("expired token: got %v, want UNAUTHENTICATED", err)
	}
	if len(auth.used) != 1 || auth.used[7].IsZero() {
		t.Errorf("only the token that got in should be recorded as used: %v", auth.used)
	}
	for _, md := range []context.Context{with(), with("secret"), with("Bearer "), with("Basic secret"),
		with("Bearer secret", "Bearer secret"), context.Background()} {
		if _, err := auth.authenticate(md); status.Code(err) != codes.Unauthenticated {
			t.Errorf("got %v, want UNAUTHENTICATED", err)
		}
	}
}
