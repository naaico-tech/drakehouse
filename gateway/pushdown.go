// Filter pushdown for PostgreSQL connectors. A connector table is a view over postgres_query with
// SELECT * of the table (see quack/server.py and oneTable), so DuckDB filters its rows only after
// all of them have crossed the network. Before a read runs, DoGetStatement replaces each such view
// in the statement with a postgres_query whose SQL carries the simple conditions of the WHERE that
// filters it (pushFilters). The conditions stay in the statement as well, so PostgreSQL only has to
// return a superset of the rows: each pushed condition is one PostgreSQL can't judge more strictly
// than DuckDB (see pushable). The rewritten statement goes through allow again, whose check accepts
// a WHERE after the table only in the narrow form safePredicate allows, so it still reads that one
// table and nothing else; if anything fails, the statement runs as sent.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"math"
	"regexp"
	"strconv"
	"strings"
)

// scan is a connector table a statement's plan reads through its view: its __pg catalog, the
// PostgreSQL schema and table, and the columns with their DuckDB types.
type scan struct {
	raw, schema, table string
	names, types       []string
}

// scansIn lists the connector views a json_serialize_plan result reads (see oneTable).
func scansIn(plan []byte) []scan {
	var root any
	if json.Unmarshal(plan, &root) != nil {
		return nil
	}
	var out []scan
	eachObject(root, func(v map[string]any) {
		if v["type"] != "LOGICAL_GET" || strings.Join(namePath(v["qname"]), ".") != "system.main.postgres_query" {
			return
		}
		params, _ := v["parameters"].([]any)
		if len(params) < 2 {
			return
		}
		p0, _ := params[0].(map[string]any)
		p1, _ := params[1].(map[string]any)
		raw, _ := p0["value"].(string)
		text, _ := p1["value"].(string)
		m := oneTable.FindStringSubmatch(text)
		if m == nil || m[3] != "" {
			return
		}
		s := scan{raw: raw, schema: unquote(m[1]), table: unquote(m[2])}
		names, _ := v["names"].([]any)
		types, _ := v["returned_types"].([]any)
		if len(names) == 0 || len(names) != len(types) {
			return
		}
		for i := range names {
			name, _ := names[i].(string)
			t, _ := types[i].(map[string]any)
			id, _ := t["id"].(string)
			s.names, s.types = append(s.names, name), append(s.types, id)
		}
		out = append(out, s)
	})
	return out
}

// eachObject calls fn on every JSON object in n, outermost first.
func eachObject(n any, fn func(map[string]any)) {
	switch v := n.(type) {
	case map[string]any:
		fn(v)
		for _, c := range v {
			eachObject(c, fn)
		}
	case []any:
		for _, c := range v {
			eachObject(c, fn)
		}
	}
}

// pushFilters returns q with its connector views replaced by filtered postgres_query calls, checked
// against the caller's grants like any statement, or "" to run q as it is.
func pushFilters(ctx context.Context, conn *sql.Conn, q string, scans []scan) string {
	var tree string
	if conn.QueryRowContext(ctx, "SELECT json_serialize_sql("+quote(q)+")::VARCHAR").Scan(&tree) != nil {
		return ""
	}
	nq, ok := rewrite(q, []byte(tree), scans)
	if !ok {
		return ""
	}
	if _, _, v, err := allow(ctx, conn, nq); err != nil || !v.readOnly {
		return ""
	}
	return nq
}

// edit replaces q[at:end] with text.
type edit struct {
	at, end int
	text    string
}

// rewrite does pushFilters' work on q's json_serialize_sql parse tree. It gives up (false) on
// anything it isn't sure keeps q's meaning, such as a column named with its catalog or schema,
// which no longer resolves once the view is replaced.
func rewrite(q string, tree []byte, scans []scan) (string, bool) {
	var root map[string]any
	if json.Unmarshal(tree, &root) != nil || root["error"] == true {
		return "", false
	}
	var edits []edit
	ok := true
	eachObject(root["statements"], func(v map[string]any) {
		if parts, _ := v["column_names"].([]any); v["class"] == "COLUMN_REF" && len(parts) > 2 {
			ok = false
		}
		if v["type"] == "SELECT_NODE" {
			if e, found := pushInto(q, v, scans); found {
				edits = append(edits, e)
			}
		}
	})
	if !ok || len(edits) == 0 {
		return "", false
	}
	for i := range edits {
		for j := range edits {
			if i != j && edits[i].at < edits[j].end && edits[j].at < edits[i].end {
				return "", false // overlapping spans: something unexpected
			}
		}
	}
	// From the last span to the first, so earlier offsets stay valid.
	for len(edits) > 0 {
		last := 0
		for i, e := range edits {
			if e.at > edits[last].at {
				last = i
			}
		}
		e := edits[last]
		q = q[:e.at] + e.text + q[e.end:]
		edits = append(edits[:last], edits[last+1:]...)
	}
	return q, true
}

// pushInto returns the edit that replaces node's FROM, a single connector view, with a filtered
// postgres_query, if its WHERE has conditions to push.
func pushInto(q string, node map[string]any, scans []scan) (edit, bool) {
	from, _ := node["from_table"].(map[string]any)
	if from["type"] != "BASE_TABLE" || from["sample"] != nil || from["at_clause"] != nil {
		return edit{}, false
	}
	if aliases, _ := from["column_name_alias"].([]any); len(aliases) > 0 {
		return edit{}, false
	}
	catalog, _ := from["catalog_name"].(string)
	schema, _ := from["schema_name"].(string)
	table, _ := from["table_name"].(string)
	var s *scan
	for i := range scans {
		if strings.EqualFold(scans[i].raw, catalog+"__pg") && strings.EqualFold(scans[i].schema, schema) &&
			strings.EqualFold(scans[i].table, table) {
			s = &scans[i]
			break
		}
	}
	if s == nil {
		return edit{}, false
	}
	alias, _ := from["alias"].(string)
	if alias == "" {
		alias = table
	}
	var conds []string
	where, _ := node["where_clause"].(map[string]any)
	terms := []any{where}
	if where["type"] == "CONJUNCTION_AND" {
		terms, _ = where["children"].([]any)
	}
	for _, t := range terms {
		if c, ok := pushable(t, alias, s); ok {
			conds = append(conds, c)
		}
	}
	at, ok1 := from["query_location"].(float64)
	n, ok2 := from["query_location_length"].(float64)
	if len(conds) == 0 || !ok1 || !ok2 || at < 0 || n <= 0 || at+n > float64(len(q)) ||
		!strings.HasPrefix(strings.ToLower(q[int(at):]), strings.ToLower(catalog)) {
		return edit{}, false
	}
	pg := "SELECT * FROM " + pgIdent(s.schema) + "." + pgIdent(s.table) + " WHERE " + strings.Join(conds, " AND ")
	return edit{int(at), int(at + n), "postgres_query(" + quote(s.raw) + ", " + quote(pg) + ") AS " + pgIdent(alias)}, true
}

var compareOps = map[string]string{"COMPARE_EQUAL": "=", "COMPARE_NOTEQUAL": "<>", "COMPARE_LESSTHAN": "<",
	"COMPARE_GREATERTHAN": ">", "COMPARE_LESSTHANOREQUALTO": "<=", "COMPARE_GREATERTHANOREQUALTO": ">="}
var flipped = map[string]string{"=": "=", "<>": "<>", "<": ">", ">": "<", "<=": ">=", ">=": "<="}

var (
	isInt       = regexp.MustCompile(`^-?[0-9]+$`)
	isNumber    = regexp.MustCompile(`^-?[0-9]+(\.[0-9]+)?$`)
	isDate      = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}$`)
	isTimestamp = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}( [0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?)?$`)
)

var intRange = map[string]float64{"SMALLINT": math.MaxInt16, "INTEGER": math.MaxInt32, "BIGINT": math.MaxInt64}

// pushable returns condition t as PostgreSQL SQL over the scan's table, if it is a comparison of
// one of its columns with a constant that PostgreSQL judges exactly as DuckDB does, or more loosely:
//   - SMALLINT, INTEGER, BIGINT, DECIMAL, DATE and TIMESTAMP: any comparison or IN, with a literal
//     of that type;
//   - VARCHAR: = and IN only, since text order depends on PostgreSQL's collation (equality under a
//     deterministic collation is byte equality, and a nondeterministic one only matches more);
//   - any column: IS [NOT] NULL.
//
// DOUBLE is left out: PostgreSQL numeric without a precision arrives as DOUBLE, and rounding it
// can make DuckDB match a row PostgreSQL wouldn't. Values go to PostgreSQL as quoted literals,
// which take the column's type.
func pushable(t any, alias string, s *scan) (string, bool) {
	m, _ := t.(map[string]any)
	typ, _ := m["type"].(string)
	switch {
	case compareOps[typ] != "":
		op := compareOps[typ]
		col, val := m["left"], m["right"]
		if _, isCol := column(col, alias, s); !isCol {
			col, val, op = val, col, flipped[op]
		}
		i, ok := column(col, alias, s)
		if !ok {
			return "", false
		}
		lit, ok := pgLiteral(val, s.types[i], op)
		return pgIdent(s.names[i]) + " " + op + " " + lit, ok
	case typ == "COMPARE_IN":
		kids, _ := m["children"].([]any)
		if len(kids) < 2 {
			return "", false
		}
		i, ok := column(kids[0], alias, s)
		if !ok {
			return "", false
		}
		var lits []string
		for _, k := range kids[1:] {
			lit, ok := pgLiteral(k, s.types[i], "=")
			if !ok {
				return "", false
			}
			lits = append(lits, lit)
		}
		return pgIdent(s.names[i]) + " IN (" + strings.Join(lits, ", ") + ")", true
	case typ == "OPERATOR_IS_NULL" || typ == "OPERATOR_IS_NOT_NULL":
		kids, _ := m["children"].([]any)
		if len(kids) != 1 {
			return "", false
		}
		i, ok := column(kids[0], alias, s)
		if !ok {
			return "", false
		}
		if typ == "OPERATOR_IS_NULL" {
			return pgIdent(s.names[i]) + " IS NULL", true
		}
		return pgIdent(s.names[i]) + " IS NOT NULL", true
	}
	return "", false
}

// column returns the index in s of the column e names: unqualified, or qualified by alias.
func column(e any, alias string, s *scan) (int, bool) {
	m, _ := e.(map[string]any)
	if m["class"] != "COLUMN_REF" {
		return 0, false
	}
	parts, _ := m["column_names"].([]any)
	var name string
	switch len(parts) {
	case 1:
		name, _ = parts[0].(string)
	case 2:
		if a, _ := parts[0].(string); !strings.EqualFold(a, alias) {
			return 0, false
		}
		name, _ = parts[1].(string)
	default:
		return 0, false
	}
	found := -1
	for i, n := range s.names {
		if strings.EqualFold(n, name) {
			if found >= 0 {
				return 0, false // two columns DuckDB can't tell apart by case
			}
			found = i
		}
	}
	return found, found >= 0
}

// literal returns constant e as a quoted PostgreSQL literal for a column of DuckDB type typ
// compared with op, if pushable allows it.
func pgLiteral(e any, typ, op string) (string, bool) {
	m, _ := e.(map[string]any)
	if m["class"] == "CAST" { // DATE '2024-01-01' and the like
		to, _ := m["type_expr"].(map[string]any)
		name, _ := to["type_name"].(string)
		if try, _ := m["try_cast"].(bool); try || !strings.EqualFold(name, typ) || (typ != "DATE" && typ != "TIMESTAMP") {
			return "", false
		}
		m, _ = m["child"].(map[string]any)
	}
	if m["class"] != "CONSTANT" {
		return "", false
	}
	l, _ := m["literal"].(map[string]any)
	kind, _ := l["kind"].(string)
	text, _ := l["text"].(string)
	ok := false
	switch {
	case intRange[typ] > 0:
		n, err := strconv.ParseFloat(text, 64)
		ok = kind == "INTEGER" && isInt.MatchString(text) && err == nil && math.Abs(n) <= intRange[typ]
	case typ == "DECIMAL":
		ok = (kind == "INTEGER" || kind == "NUMERIC") && isNumber.MatchString(text)
	case typ == "DATE":
		ok = kind == "STRING" && isDate.MatchString(text)
	case typ == "TIMESTAMP":
		ok = kind == "STRING" && isTimestamp.MatchString(text)
	case typ == "VARCHAR":
		ok = kind == "STRING" && op == "="
	}
	return "'" + strings.ReplaceAll(text, "'", "''") + "'", ok
}

func pgIdent(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

// safePredicate reports whether p, the WHERE of a postgres_query on a connector table, can only
// filter that table's rows: quoted column names and quoted literals compared with = <> < > <= >=,
// IN lists, IS [NOT] NULL, joined by AND, OR and NOT, with "(" only where it can't open a function
// call's arguments and never two names or literals in a row. No numbers, casts, other operators or subqueries, so nothing in it can read
// another table. Everything pushFilters writes passes.
func safePredicate(p string) bool {
	prev, depth := "start", 0
	for i := 0; i < len(p); {
		c := p[i]
		var tok, kind string
		switch {
		case c == ' ':
			i++
			continue
		case c == '"' || c == '\'':
			j := i + 1
			for ; j < len(p); j++ {
				if p[j] == c {
					if j+1 < len(p) && p[j+1] == c {
						j++
						continue
					}
					break
				}
			}
			if j >= len(p) {
				return false
			}
			tok, kind = p[i:j+1], "value"
			if c == '"' {
				kind = "name"
			}
		case c == '=' || c == '<' || c == '>':
			j := i
			for j < len(p) && (p[j] == '=' || p[j] == '<' || p[j] == '>') {
				j++
			}
			tok, kind = p[i:j], "op"
			if tok != "=" && tok != "<>" && tok != "<" && tok != ">" && tok != "<=" && tok != ">=" {
				return false
			}
		case c == '(' || c == ')' || c == ',':
			tok, kind = p[i:i+1], p[i:i+1]
		case c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z':
			j := i
			for j < len(p) && (p[j] >= 'A' && p[j] <= 'Z' || p[j] >= 'a' && p[j] <= 'z') {
				j++
			}
			tok = p[i:j]
			kind = strings.ToUpper(tok)
			if kind != "AND" && kind != "OR" && kind != "NOT" && kind != "IS" && kind != "NULL" && kind != "IN" {
				return false
			}
		default:
			return false
		}
		if (kind == "name" || kind == "value") && (prev == "name" || prev == "value") {
			return false // "type" 'text' is a typed literal, which runs the type's input function
		}
		switch kind {
		case "(":
			if prev != "start" && prev != "AND" && prev != "OR" && prev != "NOT" && prev != "IN" && prev != "(" {
				return false
			}
			depth++
		case ")":
			if depth--; depth < 0 {
				return false
			}
		}
		prev = kind
		i += len(tok)
	}
	return depth == 0 && prev != "start"
}
