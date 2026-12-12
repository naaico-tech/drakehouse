package main

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

type getTables struct {
	catalog, schema, table *string
	types                  []string
	withSchema             bool
}

func (g getTables) GetCatalog() *string                { return g.catalog }
func (g getTables) GetDBSchemaFilterPattern() *string  { return g.schema }
func (g getTables) GetTableNameFilterPattern() *string { return g.table }
func (g getTables) GetTableTypes() []string            { return g.types }
func (g getTables) GetIncludeSchema() bool             { return g.withSchema }

// lines renders each row of rec as its string columns joined by |.
func lines(rec arrow.RecordBatch) []string {
	var out []string
	for i := range int(rec.NumRows()) {
		var cols []string
		for _, c := range rec.Columns() {
			if s, ok := c.(*array.String); ok {
				cols = append(cols, s.Value(i))
			}
		}
		out = append(out, strings.Join(cols, "|"))
	}
	return out
}

// The browsing calls answer from the private catalog: only granted schemas and tables show,
// filters apply, and include_schema gives each table's columns.
func TestBrowse(t *testing.T) {
	db := openDuckDB(t)
	for _, q := range []string{
		"ATTACH ':memory:' AS lake", "CREATE MACRO lake.current_snapshot() AS TABLE SELECT 1::UBIGINT AS id",
		"CREATE SCHEMA lake.sales", "CREATE SCHEMA lake.crm", "CREATE SCHEMA lake.secret",
		"CREATE TABLE lake.sales.orders (id INT, amount DECIMAL(18, 3))",
		"CREATE VIEW lake.sales.big AS SELECT * FROM lake.sales.orders WHERE amount > 100",
		"CREATE TABLE lake.crm.customers (id INT, name VARCHAR)",
		"CREATE TABLE lake.crm.regions (id INT, name VARCHAR)",
		"CREATE TABLE lake.secret.salaries (id INT)",
		"CREATE TABLE tokens (t VARCHAR)",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	reader := &principal{name: "reader", grants: []grant{{schema: "sales"}, {schema: "crm", table: "regions"}}}
	local, done, err := privateCatalog(ctx, conn, reader)
	if err != nil {
		t.Fatal(err)
	}
	defer done()

	str := func(s string) *string { return &s }
	check := func(name string, rec arrow.RecordBatch, err error, want ...string) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := lines(rec); !slices.Equal(got, want) {
			t.Errorf("%s: got %q, want %q", name, got, want)
		}
	}
	rec, err := catalogsOf(ctx, local)
	check("catalogs", rec, err, "lake")
	rec, err = schemasOf(ctx, local, nil, nil)
	check("schemas", rec, err, "lake|crm", "lake|sales")
	rec, err = schemasOf(ctx, local, str("lake"), str("s%"))
	check("schemas like s%", rec, err, "lake|sales")
	rec, err = schemasOf(ctx, local, str("memory"), nil)
	check("schemas of memory", rec, err)
	rec, err = tablesOf(ctx, local, getTables{})
	check("tables", rec, err, "lake|crm|regions|BASE TABLE", "lake|sales|big|VIEW", "lake|sales|orders|BASE TABLE")
	rec, err = tablesOf(ctx, local, getTables{table: str("%or%"), types: []string{"BASE TABLE"}})
	check("tables like %or%", rec, err, "lake|sales|orders|BASE TABLE")
	rec, err = tablesOf(ctx, local, getTables{schema: str("secret")})
	check("ungranted schema", rec, err)

	rec, err = tablesOf(ctx, local, getTables{schema: str("sales"), withSchema: true})
	check("tables with schema", rec, err, "lake|sales|big|VIEW", "lake|sales|orders|BASE TABLE")
	var got []string
	for i := range int(rec.NumRows()) {
		s, err := flight.DeserializeSchema(rec.Column(4).(*array.Binary).Value(i), memory.DefaultAllocator)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, fmt.Sprint(s.Field(1).Name, " ", s.Field(1).Type))
	}
	if want := []string{"amount decimal(18, 3)", "amount decimal(18, 3)"}; !slices.Equal(got, want) {
		t.Errorf("table schemas: got %q, want %q", got, want)
	}
}
