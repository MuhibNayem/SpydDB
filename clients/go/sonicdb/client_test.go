package sonicdb_test

// The Go driver against a running server.
//
// The server's address comes from SONICDB_ADDRESS and its credential from
// SONICDB_TOKEN, so the suite skips rather than fails on a checkout without
// one. What it proves is what only a server can: the frame format, the
// authentication, the typed values in both directions, and the pool.

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/sonicdb/sonicdb-go/sonicdb"
)

func address(t *testing.T) (string, string) {
	t.Helper()
	host := os.Getenv("SONICDB_ADDRESS")
	if host == "" {
		t.Skip("SONICDB_ADDRESS is not set")
	}
	token := os.Getenv("SONICDB_TOKEN")
	if token == "" {
		token = "go-token"
	}
	return host, token
}

func open(t *testing.T) *sonicdb.Client {
	t.Helper()
	host, token := address(t)
	client, err := sonicdb.Open("sonicdb://bench:" + token + "@" + host + "/bench")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { client.Close() })
	return client
}

func TestPing(t *testing.T) {
	client := open(t)
	if err := client.Ping(context.Background()); err != nil {
		t.Fatalf("ping: %v", err)
	}
}

func TestCreateInsertAndReadTypedValues(t *testing.T) {
	client := open(t)
	ctx := context.Background()
	if _, err := client.Exec(ctx, "drop collection if exists go_probe"); err != nil {
		t.Fatalf("drop: %v", err)
	}
	if _, err := client.Exec(ctx,
		"create collection go_probe { id: u64 primary, name: text, score: f64, ok: bool, at: timestamp }"); err != nil {
		t.Fatalf("create: %v", err)
	}
	affected, err := client.Exec(ctx,
		`go_probe | insert [{ id: 18446744073709551000, name: "one", score: 1.5, ok: true, at: "2026-01-02T03:04:05Z" }]`)
	if err != nil {
		t.Fatalf("insert: %v", err)
	}
	if affected != 1 {
		t.Fatalf("insert affected %d rows, want 1", affected)
	}
	rows, err := client.Query(ctx, "go_probe | pick id, name, score, ok, at")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("got %d rows, want 1", len(rows))
	}
	row := rows[0]
	// A u64 above MaxInt64 must survive, which is the whole reason the driver
	// keeps the wire's number rather than a float64.
	if id, ok := row.Value(0).AsUint64(); !ok || id != 18446744073709551000 {
		t.Fatalf("id = %v (ok %v), want 18446744073709551000", row.Value(0).Raw, ok)
	}
	// And AsInt64 must refuse it rather than wrap.
	if _, ok := row.Value(0).AsInt64(); ok {
		t.Fatal("a u64 above MaxInt64 read as an int64")
	}
	if name, ok := row.Value(1).AsString(); !ok || name != "one" {
		t.Fatalf("name = %v, want one", row.Value(1).Raw)
	}
	if score, ok := row.Value(2).AsFloat64(); !ok || score != 1.5 {
		t.Fatalf("score = %v, want 1.5", row.Value(2).Raw)
	}
	if ok, good := row.Value(3).AsBool(); !good || !ok {
		t.Fatalf("ok = %v, want true", row.Value(3).Raw)
	}
	at, ok := row.Value(4).AsTime()
	if !ok || at.UTC().Format(time.RFC3339) != "2026-01-02T03:04:05Z" {
		t.Fatalf("at = %v, want 2026-01-02T03:04:05Z", row.Value(4).Raw)
	}
}

func TestBoundParameters(t *testing.T) {
	client := open(t)
	ctx := context.Background()
	if _, err := client.Exec(ctx, "drop collection if exists go_params"); err != nil {
		t.Fatalf("drop: %v", err)
	}
	if _, err := client.Exec(ctx, "create collection go_params { id: u64 primary, label: text }"); err != nil {
		t.Fatalf("create: %v", err)
	}
	for id, label := range map[uint64]string{1: "one", 2: "two", 3: "three"} {
		if _, err := client.Exec(ctx, "go_params | insert [{ id: $1, label: $2 }]", id, label); err != nil {
			t.Fatalf("insert %d: %v", id, err)
		}
	}
	rows, err := client.Query(ctx, "go_params | where id == $1 | pick label", uint64(2))
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("got %d rows, want 1", len(rows))
	}
	if label, ok := rows[0].Value(0).AsString(); !ok || label != "two" {
		t.Fatalf("label = %v, want two", rows[0].Value(0).Raw)
	}
}

func TestNullIsDistinctFromAbsent(t *testing.T) {
	client := open(t)
	ctx := context.Background()
	if _, err := client.Exec(ctx, "drop collection if exists go_nulls"); err != nil {
		t.Fatalf("drop: %v", err)
	}
	if _, err := client.Exec(ctx, "create collection go_nulls { id: u64 primary, note: text }"); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := client.Exec(ctx, "go_nulls | insert [{ id: 1, note: null }]"); err != nil {
		t.Fatalf("insert: %v", err)
	}
	rows, err := client.Query(ctx, "go_nulls | pick note")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if !rows[0].Value(0).Null() {
		t.Fatalf("note = %v, want NULL", rows[0].Value(0).Raw)
	}
	if _, ok := rows[0].Value(0).AsString(); ok {
		t.Fatal("a NULL read as a string")
	}
}

func TestAnErrorIsAnError(t *testing.T) {
	client := open(t)
	_, err := client.Query(context.Background(), "select absent from nowhere")
	if err == nil {
		t.Fatal("a statement over a missing collection answered a result")
	}
}

func TestPoolReusesAConnection(t *testing.T) {
	host, token := address(t)
	pool, err := sonicdb.NewPool("sonicdb://bench:"+token+"@"+host+"/bench", 4, 4)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	defer pool.Close()
	ctx := context.Background()
	for i := 0; i < 10; i++ {
		if _, err := pool.Query(ctx, "system | stats catalog"); err != nil {
			t.Fatalf("pool query %d: %v", i, err)
		}
	}
	// A pooled connection is authenticated once and reused, so ten calls cost
	// one connection rather than ten.
	if got := pool.Open(); got > 1 {
		t.Fatalf("the pool opened %d connections for ten serial calls", got)
	}
}
