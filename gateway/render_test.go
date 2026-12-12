package main

// The rendering tests use the embedded DuckDB as the oracle: it prepares each template
// itself, so its parameter count and its results with natively bound values are what the
// rendered SQL must reproduce.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"math"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func openDuckDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1) // one connection, so session settings stick
	clear(checks.m)       // each test's lake starts at snapshot 1, with its own tables
	t.Cleanup(func() { db.Close() })
	return db
}

// numInput is DuckDB's own count of the parameters in q.
func numInput(t *testing.T, db *sql.DB, q string) int {
	t.Helper()
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	n := -1
	err = conn.Raw(func(dc any) error {
		st, err := dc.(driver.Conn).Prepare(q)
		if err != nil {
			return err
		}
		defer st.Close()
		n = st.NumInput()
		return nil
	})
	if err != nil {
		t.Fatalf("DuckDB cannot prepare %q: %v", q, err)
	}
	return n
}

// rows runs q and prints every value, so results compare as text.
func rows(t *testing.T, db *sql.DB, q string, args ...any) string {
	t.Helper()
	r, err := db.Query(q, args...)
	if err != nil {
		t.Fatalf("query %q: %v", q, err)
	}
	defer r.Close()
	cols, _ := r.Columns()
	var out []string
	for r.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := r.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		out = append(out, fmt.Sprint(vals...))
	}
	if err := r.Err(); err != nil {
		t.Fatalf("query %q: %v", q, err)
	}
	return strings.Join(out, "\n")
}

// int64Batch is one row of BIGINT parameters.
func int64Batch(vals []int64) arrow.RecordBatch {
	fields := make([]arrow.Field, len(vals))
	cols := make([]arrow.Array, len(vals))
	for i, v := range vals {
		b := array.NewInt64Builder(memory.DefaultAllocator)
		b.Append(v)
		cols[i] = b.NewArray()
		fields[i] = arrow.Field{Name: fmt.Sprint(i), Type: arrow.PrimitiveTypes.Int64}
	}
	return array.NewRecordBatch(arrow.NewSchema(fields, nil), cols, 1)
}

func oneColumn(col arrow.Array) arrow.RecordBatch {
	schema := arrow.NewSchema([]arrow.Field{{Name: "0", Type: col.DataType(), Nullable: true}}, nil)
	return array.NewRecordBatch(schema, []arrow.Array{col}, int64(col.Len()))
}

func fromJSON(t *testing.T, dt arrow.DataType, js string) arrow.Array {
	t.Helper()
	a, _, err := array.FromJSON(memory.DefaultAllocator, dt, strings.NewReader(js))
	if err != nil {
		t.Fatalf("FromJSON %s %s: %v", dt, js, err)
	}
	return a
}

// checkTemplate asserts that the scanner finds the placeholders DuckDB finds, and that the
// rendered SQL gives the same result as DuckDB binding the same values natively.
func checkTemplate(t *testing.T, db *sql.DB, q string, vals []int64) {
	t.Helper()
	ph, err := placeholders(q)
	if err != nil {
		t.Fatalf("%q: %v", q, err)
	}
	need := 0
	for _, p := range ph {
		need = max(need, p.param+1)
	}
	if want := numInput(t, db, q); need != want {
		t.Fatalf("%q: found %d parameters, DuckDB finds %d", q, need, want)
	}
	vals = vals[:need]
	got, err := bind(q, int64Batch(vals), 0)
	if err != nil {
		t.Fatalf("%q: %v", q, err)
	}
	args := make([]any, len(vals))
	for i, v := range vals {
		args[i] = v
	}
	if want, have := rows(t, db, q, args...), rows(t, db, got); want != have {
		t.Fatalf("%q rendered as %q\n got  %s\n want %s", q, got, have, want)
	}
}

func TestPlaceholdersMatchDuckDB(t *testing.T) {
	db := openDuckDB(t)
	for _, q := range []string{
		"SELECT 42",
		"SELECT ?",
		"SELECT ? + ?",
		"SELECT '?' AS a, ?",
		"SELECT 'it''s ?', ?",
		"SELECT '', ?, ''''",
		`SELECT 'a\', ?`,        // no backslash escapes in a plain string
		`SELECT E'\' ?', ?`,     // but E-strings take them
		`SELECT e'a\\', ?`,      // an escaped backslash ends the E-string normally
		`SELECT E'x''?', ?`,     // doubled quote inside an E-string
		`SELECT 1 AS "?", ?`,    // quoted identifier
		`SELECT 1 AS "a""?", ?`, // doubled quote inside a quoted identifier
		"SELECT $$ ? $$, ?",     // dollar-quoted string
		"SELECT $tag$ it's ? $ $$ $tag$, ?",
		"SELECT ? -- ?\n",
		"SELECT ? -- ? and no newline",
		"SELECT /* ? */ ?",
		"SELECT /* /* ? */ ? */ ?", // nested block comment
		"SELECT 1 /* ' */, ?",
		"SELECT '--', ?, '/*'",
		"SELECT 1-?",
		"SELECT 1 - -?",
		"SELECT $1, $1 + $2",
		"SELECT $2, $1",
		"SELECT ?2, ?1, ?2",
		"SELECT ?1 + $2",
		"SELECT $1::VARCHAR || '$1'",
		"SELECT ?::VARCHAR",
		"SELECT [?, ?]",
		"SELECT {'k?': ?}",
		"SELECT x FROM (SELECT ? AS x) WHERE x = ?",
		"SELECT 1.5e3 + ?, 1::INT + ?",
		"SELECT ?\n-- trailing ?",
		"SELECT 'multi\nline ?', ?",
		"SELECT 'é?✓', ?",
		"SELECT ? IS NULL",
		"SELECT ?;",
	} {
		checkTemplate(t, db, q, []int64{-5, 7, -9, 11})
	}
}

// TestRandomTemplates builds templates from tricky pieces at random, so pieces meet in
// combinations nobody listed by hand.
func TestRandomTemplates(t *testing.T) {
	db := openDuckDB(t)
	pieces := []string{
		"?", "1-?", "'?'", "'it''s ?'", `E'\' ?'`, `E'\\'`, `'\'`, "$$?$$", "$q$ '? $q$",
		"/* ? */ ?", "/* /* ' */ */ ?", "-- ' ?\n?", `1 AS "?"`, `1 AS "x""?"`, "('?' || ?::VARCHAR)",
		"[?]", "?::VARCHAR", "'--'", "'/*'",
	}
	rng := rand.New(rand.NewSource(1))
	vals := make([]int64, 64)
	for i := range vals {
		vals[i] = int64(i+1) * int64(1-2*(i%2)) // alternately negative, to try 1-? as 1--1
	}
	for range 500 {
		items := make([]string, 1+rng.Intn(6))
		for i := range items {
			items[i] = pieces[rng.Intn(len(pieces))]
		}
		checkTemplate(t, db, "SELECT "+strings.Join(items, ", "), vals)
	}
}

func TestLiterals(t *testing.T) {
	db := openDuckDB(t)
	if _, err := db.Exec("SET TimeZone = 'UTC'"); err != nil {
		t.Fatal(err)
	}
	floats := array.NewFloat64Builder(memory.DefaultAllocator)
	floats.AppendValues([]float64{math.NaN(), math.Inf(1), math.Inf(-1), 0.1, -1e300}, nil)
	blobs := array.NewBinaryBuilder(memory.DefaultAllocator, arrow.BinaryTypes.Binary)
	blobs.AppendValues([][]byte{{0, '\'', '\\', 'x', 0xff}, {}}, nil)
	for _, c := range []struct {
		col       arrow.Array
		typ, text string // DuckDB's typeof(v) and v::VARCHAR, one line per row
	}{
		{fromJSON(t, arrow.FixedWidthTypes.Boolean, "[true, false, null]"), "BOOLEAN", "true\nfalse\n<nil>"},
		{fromJSON(t, arrow.PrimitiveTypes.Int8, "[-128, 127]"), "TINYINT", "-128\n127"},
		{fromJSON(t, arrow.PrimitiveTypes.Int16, "[-32768]"), "SMALLINT", "-32768"},
		{fromJSON(t, arrow.PrimitiveTypes.Int32, "[-2147483648]"), "INTEGER", "-2147483648"},
		{fromJSON(t, arrow.PrimitiveTypes.Int64, "[-9223372036854775808, null]"), "BIGINT", "-9223372036854775808\n<nil>"},
		{fromJSON(t, arrow.PrimitiveTypes.Uint8, "[255]"), "UTINYINT", "255"},
		{fromJSON(t, arrow.PrimitiveTypes.Uint16, "[65535]"), "USMALLINT", "65535"},
		{fromJSON(t, arrow.PrimitiveTypes.Uint32, "[4294967295]"), "UINTEGER", "4294967295"},
		{fromJSON(t, arrow.PrimitiveTypes.Uint64, "[18446744073709551615]"), "UBIGINT", "18446744073709551615"},
		{fromJSON(t, arrow.PrimitiveTypes.Float32, "[0.1, -2.5]"), "FLOAT", "0.1\n-2.5"},
		{floats.NewArray(), "DOUBLE", "nan\ninf\n-inf\n0.1\n-1e+300"},
		{fromJSON(t, &arrow.Decimal128Type{Precision: 10, Scale: 2}, `["123.45", "-0.05", "0"]`), "DECIMAL(10,2)", "123.45\n-0.05\n0.00"},
		{fromJSON(t, &arrow.Decimal128Type{Precision: 38, Scale: 0}, `["99999999999999999999999999999999999999"]`), "DECIMAL(38,0)", "99999999999999999999999999999999999999"},
		{fromJSON(t, arrow.BinaryTypes.String, `["it's", "a\\b", "\"; DROP TABLE t; --", "?", "$1", "", "é ✓ 漢字", null]`),
			"VARCHAR", "it's\na\\b\n\"; DROP TABLE t; --\n?\n$1\n\né ✓ 漢字\n<nil>"},
		{fromJSON(t, arrow.BinaryTypes.LargeString, `["x'y"]`), "VARCHAR", "x'y"},
		{fromJSON(t, arrow.BinaryTypes.StringView, `["x'y"]`), "VARCHAR", "x'y"},
		{blobs.NewArray(), "BLOB", `\x00\x27\x5Cx\xFF` + "\n"}, // DuckDB prints ' and \ as \x27 and \x5C
		{fromJSON(t, arrow.FixedWidthTypes.Date32, "[19782, 0, -719162, null]"), "DATE", "2024-02-29\n1970-01-01\n0001-01-01\n<nil>"},
		{fromJSON(t, arrow.FixedWidthTypes.Date64, "[1709164800000]"), "DATE", "2024-02-29"},
		{fromJSON(t, &arrow.TimestampType{Unit: arrow.Second}, "[1709210096]"), "TIMESTAMP_S", "2024-02-29 12:34:56"},
		{fromJSON(t, &arrow.TimestampType{Unit: arrow.Millisecond}, "[1709210096123]"), "TIMESTAMP_MS", "2024-02-29 12:34:56.123"},
		{fromJSON(t, &arrow.TimestampType{Unit: arrow.Microsecond}, "[1709210096123456, -1]"), "TIMESTAMP", "2024-02-29 12:34:56.123456\n1969-12-31 23:59:59.999999"},
		{fromJSON(t, &arrow.TimestampType{Unit: arrow.Nanosecond}, "[1709210096123456789]"), "TIMESTAMP_NS", "2024-02-29 12:34:56.123456789"},
		{fromJSON(t, &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "America/New_York"}, "[1709210096123456]"), "TIMESTAMP WITH TIME ZONE", "2024-02-29 12:34:56.123456+00"},
		{fromJSON(t, arrow.FixedWidthTypes.Timestamp_ms, "[1709210096123]"), "TIMESTAMP WITH TIME ZONE", "2024-02-29 12:34:56.123+00"},
		{fromJSON(t, arrow.FixedWidthTypes.Time32s, "[45296]"), "TIME", "12:34:56"},
		{fromJSON(t, arrow.FixedWidthTypes.Time64us, "[45296123456]"), "TIME", "12:34:56.123456"},
		{fromJSON(t, arrow.Null, "[null]"), `"NULL"`, "<nil>"},
	} {
		rec := oneColumn(c.col)
		var types, texts []string
		for i := 0; i < c.col.Len(); i++ {
			q, err := bind("SELECT typeof(v), v::VARCHAR FROM (SELECT ? AS v)", rec, i)
			if err != nil {
				t.Fatalf("%s row %d: %v", c.col.DataType(), i, err)
			}
			var typ string
			var text sql.NullString
			if err := db.QueryRow(q).Scan(&typ, &text); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
			types = append(types, typ)
			texts = append(texts, map[bool]string{true: text.String, false: "<nil>"}[text.Valid])
		}
		for _, typ := range types {
			if typ != c.typ {
				t.Errorf("%s: DuckDB type %s, want %s", c.col.DataType(), typ, c.typ)
			}
		}
		if got := strings.Join(texts, "\n"); got != c.text {
			t.Errorf("%s: got %q, want %q", c.col.DataType(), got, c.text)
		}
	}
}

// TestStringsRoundTrip renders random strings made of quoting characters and checks each
// comes back unchanged: whatever a string holds, it stays one value.
func TestStringsRoundTrip(t *testing.T) {
	db := openDuckDB(t)
	alphabet := []rune("'\"\\?$-/*;\n\t xE()é✓")
	rng := rand.New(rand.NewSource(2))
	for range 2000 {
		r := make([]rune, rng.Intn(12))
		for i := range r {
			r[i] = alphabet[rng.Intn(len(alphabet))]
		}
		want := string(r)
		b := array.NewStringBuilder(memory.DefaultAllocator)
		b.Append(want)
		q, err := bind("SELECT ?, count(*) FROM range(3)", oneColumn(b.NewArray()), 0)
		if err != nil {
			t.Fatal(err)
		}
		var got string
		var n int
		if err := db.QueryRow(q).Scan(&got, &n); err != nil || got != want || n != 3 {
			t.Fatalf("%q rendered as %q: got %q, %d rows, err %v", want, q, got, n, err)
		}
	}
}

func TestRenderErrors(t *testing.T) {
	for _, q := range []string{
		"SELECT ?, $1", // mixed styles
		"SELECT ?1, ?",
		"SELECT $name",       // named parameters
		"SELECT $0",          // parameters count from 1
		"SELECT 'unclosed ?", // unterminated pieces
		`SELECT "unclosed`,
		"SELECT E'\\'",
		"SELECT /* /* */ ?",
		"SELECT $x$ ?",
	} {
		if _, err := placeholders(q); err == nil {
			t.Errorf("%q: no error", q)
		}
	}
	if _, err := bind("SELECT ?, ?", int64Batch([]int64{1}), 0); err == nil {
		t.Error("too few parameters accepted")
	}
	if _, err := bind("SELECT ?", int64Batch([]int64{1, 2}), 0); err == nil {
		t.Error("too many parameters accepted")
	}
	if _, err := bind("SELECT ?", nil, 0); err == nil {
		t.Error("missing parameters accepted")
	}
	if q, err := bind("SELECT '?'", nil, 0); err != nil || q != "SELECT '?'" {
		t.Errorf("statement without parameters changed: %q, %v", q, err)
	}
	nul := array.NewStringBuilder(memory.DefaultAllocator)
	nul.Append("a\x00b")
	if _, err := bind("SELECT ?", oneColumn(nul.NewArray()), 0); err == nil {
		t.Error("NUL in a string accepted")
	}
	list := fromJSON(t, arrow.ListOf(arrow.PrimitiveTypes.Int64), "[[1]]")
	if _, err := bind("SELECT ?", oneColumn(list), 0); err == nil {
		t.Error("unsupported type accepted")
	}
	if q, err := withNulls("SELECT ?, $$?$$"); err != nil || q != "SELECT  NULL, $$?$$" {
		t.Errorf("withNulls: %q, %v", q, err)
	}
}

func TestPool(t *testing.T) {
	ctx := context.Background()
	stand := func() (*sql.DB, error) { return new(sql.DB), nil } // stand-ins: the pool only hands them out
	p := newPool([]*quackServer{{uri: "q", slots: 2, open: stand}}, 50*time.Millisecond)
	db1, err1 := p.acquire(ctx)
	db2, err2 := p.acquire(ctx)
	if err1 != nil || err2 != nil || db1 == db2 {
		t.Fatal(err1, err2)
	}
	if _, err := p.acquire(ctx); status.Code(err) != codes.ResourceExhausted || grpcError(err) != err {
		t.Fatalf("full pool: got %v, want RESOURCE_EXHAUSTED kept as is", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := p.acquire(cancelled); status.Code(err) != codes.Canceled {
		t.Fatalf("cancelled client: got %v", err)
	}

	p.wait = 5 * time.Second
	got := make(chan error)
	go func() {
		db, err := p.acquire(ctx)
		if err == nil {
			p.release(db)
		}
		got <- err
	}()
	select {
	case err := <-got:
		t.Fatalf("third query did not wait: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	p.release(db1)
	if err := <-got; err != nil {
		t.Fatalf("queued query: %v", err)
	}
	p.release(db2)

	// Many at once: all run, never more than the pool size together, never sharing an instance.
	var running, peak atomic.Int32
	var inUse sync.Map
	var wg sync.WaitGroup
	for range 40 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			db, err := p.acquire(ctx)
			if err != nil {
				t.Error(err)
				return
			}
			if _, busy := inUse.LoadOrStore(db, true); busy {
				t.Error("instance handed out twice")
			}
			n := running.Add(1)
			for m := peak.Load(); n > m && !peak.CompareAndSwap(m, n); m = peak.Load() {
			}
			time.Sleep(time.Millisecond)
			running.Add(-1)
			inUse.Delete(db)
			p.release(db)
		}()
	}
	wg.Wait()
	if peak.Load() != 2 {
		t.Fatalf("peak concurrency %d, want 2", peak.Load())
	}
}
