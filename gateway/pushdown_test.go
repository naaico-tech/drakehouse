package main

import (
	"database/sql"
	"strings"
	"testing"
)

// A connector table as the plan describes its view (see scansIn).
var customers = scan{raw: "pos__pg", schema: "public", table: "customers",
	names: []string{"id", "Region", "name", "amount", "score", "d", "ts", "tz"},
	types: []string{"INTEGER", "SMALLINT", "VARCHAR", "DECIMAL", "DOUBLE", "DATE", "TIMESTAMP", "TIMESTAMP WITH TIME ZONE"}}

func TestRewrite(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	view := func(where string) string {
		return `postgres_query('pos__pg', 'SELECT * FROM "public"."customers" WHERE ` + where + `') AS `
	}
	for _, c := range []struct{ q, want string }{
		{`SELECT * FROM pos.public.customers WHERE id > 10 AND region = 3 AND name = 'o''k' AND tz IS NULL`,
			`SELECT * FROM ` + view(`"id" > ''10'' AND "Region" = ''3'' AND "name" = ''o''''k'' AND "tz" IS NULL`) + `"customers" WHERE id > 10 AND region = 3 AND name = 'o''k' AND tz IS NULL`},
		{`/* dash */ SELECT 'é€', c.id FROM pos.public.customers c WHERE 5 < c.id AND c.name IN ('a', 'b')`,
			`/* dash */ SELECT 'é€', c.id FROM ` + view(`"id" > ''5'' AND "name" IN (''a'', ''b'')`) + `"c" WHERE 5 < c.id AND c.name IN ('a', 'b')`},
		{`SELECT count(*) FROM pos.public.customers WHERE d >= DATE '2024-01-01' AND ts < '2024-02-01 10:00:00' AND amount <= 9.5`,
			`SELECT count(*) FROM ` + view(`"d" >= ''2024-01-01'' AND "ts" < ''2024-02-01 10:00:00'' AND "amount" <= ''9.5''`) + `"customers" WHERE d >= DATE '2024-01-01' AND ts < '2024-02-01 10:00:00' AND amount <= 9.5`},
		{`SELECT * FROM (SELECT * FROM pos.public.customers WHERE id = 1) s`,
			`SELECT * FROM (SELECT * FROM ` + view(`"id" = ''1''`) + `"customers" WHERE id = 1) s`},
		// What can't be pushed stays only in DuckDB; the rest still goes.
		{`SELECT * FROM pos.public.customers WHERE name > 'm' AND score > 1 AND region = 99999 AND id = 1.5 AND tz > '2024-01-01' AND lower(name) = 'x' AND id = 2`,
			`SELECT * FROM ` + view(`"id" = ''2''`) + `"customers" WHERE name > 'm' AND score > 1 AND region = 99999 AND id = 1.5 AND tz > '2024-01-01' AND lower(name) = 'x' AND id = 2`},
		// Nothing to push, an OR, a join, another table, or a column named through its catalog: unchanged.
		{`SELECT * FROM pos.public.customers`, ""},
		{`SELECT * FROM pos.public.customers WHERE id = 1 OR id = 2`, ""},
		{`SELECT * FROM pos.public.customers a JOIN pos.public.customers b ON a.id = b.id WHERE a.id = 1`, ""},
		{`SELECT * FROM pos.public.orders WHERE id = 1`, ""},
		{`SELECT pos.public.customers.id FROM pos.public.customers WHERE id = 1`, ""},
	} {
		var tree string
		if err := db.QueryRow("SELECT json_serialize_sql(?)::VARCHAR", c.q).Scan(&tree); err != nil {
			t.Fatal(err)
		}
		got, ok := rewrite(c.q, []byte(tree), []scan{customers})
		if got != c.want || ok != (c.want != "") {
			t.Errorf("%s\n got %s\nwant %s", c.q, got, c.want)
			continue
		}
		if !ok {
			continue
		}
		// The result parses, and the SQL it pushes passes the check allow runs on it.
		var parsed string
		if err := db.QueryRow("SELECT json_serialize_sql(?)::VARCHAR", got).Scan(&parsed); err != nil ||
			strings.Contains(parsed, `"error":true`) {
			t.Errorf("%s: rewritten statement doesn't parse: %v %s", c.q, err, parsed)
		}
		_, rest, _ := strings.Cut(got, `postgres_query('pos__pg', '`)
		pushed, _, _ := strings.Cut(rest, `') AS`)
		pushed = strings.ReplaceAll(pushed, "''", "'")
		if m := oneTable.FindStringSubmatch(pushed); m == nil || !safePredicate(m[3]) {
			t.Errorf("%s: pushed SQL %q isn't accepted as one table", c.q, pushed)
		}
	}
}

func TestSafePredicate(t *testing.T) {
	for _, c := range []struct {
		p    string
		want bool
	}{
		{`"id" > '10' AND "name" IN ('a', 'b') AND "x" IS NOT NULL`, true},
		{`("a" = '1' OR NOT "b" = '2') AND "c" IS NULL`, true},
		{`"o""k" = 'it''s'`, true},
		{`"pg_sleep"('10') IS NULL`, false},    // a function call
		{`"id" = "regclass" 'secrets'`, false}, // a typed literal
		{`"id" = (SELECT '1')`, false},         // a subquery
		{`"id" = '1'; DROP TABLE x`, false},    // a second statement
		{`"id" = '1' -- `, false},              // a comment
		{`"id"::text = '1'`, false},            // a cast
		{`"id" = 1`, false},                    // an unquoted number
		{`"id" = '1' AND ("b" = '2'`, false},   // unbalanced
		{`"id" = 'open`, false},                // an open literal
		{`"id" = E'\x41'`, false},              // an escape string
		{`"id" = $$x$$`, false},                // dollar quoting
		{``, false},
	} {
		if got := safePredicate(c.p); got != c.want {
			t.Errorf("safePredicate(%q) = %v, want %v", c.p, got, c.want)
		}
	}
}
