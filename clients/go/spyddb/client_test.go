package spyddb_test

// The Go driver against a running server.
//
// The server's address comes from SPYDDB_ADDRESS and its credential from
// SPYDDB_TOKEN, so the suite skips rather than fails on a checkout without
// one. What it proves is what only a server can: the frame format, the
// authentication, the typed values in both directions, and the pool.

import (
	"context"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/spyddb/spyddb-go/spyddb"
)

func address(t *testing.T) (string, string, string) {
	t.Helper()
	host := os.Getenv("SPYDDB_ADDRESS")
	if host == "" {
		t.Skip("SPYDDB_ADDRESS is not set")
	}
	user := os.Getenv("SPYDDB_USER")
	if user == "" {
		user = "bench"
	}
	token := os.Getenv("SPYDDB_TOKEN")
	if token == "" {
		token = "go-token"
	}
	return host, user, token
}

func liveDSN(t *testing.T) string {
	t.Helper()
	host, user, token := address(t)
	query := url.Values{}
	if tlsFlag := os.Getenv("SPYDDB_TLS"); tlsFlag != "" {
		query.Set("tls", tlsFlag)
	}
	if ca := os.Getenv("SPYDDB_CA"); ca != "" {
		query.Set("ca", ca)
	}
	if serverName := os.Getenv("SPYDDB_SERVER_NAME"); serverName != "" {
		query.Set("server_name", serverName)
	}
	u := &url.URL{
		Scheme:   "spyddb",
		User:     url.UserPassword(user, token),
		Host:     host,
		Path:     "/" + user,
		RawQuery: query.Encode(),
	}
	return u.String()
}

func open(t *testing.T) *spyddb.Client {
	t.Helper()
	client, err := spyddb.Open(liveDSN(t))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { client.Close() })
	return client
}

func TestMagicHeaderMatchesSpydWire(t *testing.T) {
	want := [4]byte{'S', 'P', 'D', '1'}
	if spyddb.Magic != want {
		t.Fatalf("Magic = %v, want %v", spyddb.Magic, want)
	}
}

func TestOpenRejectsInvalidTLSQueryAndMissingCA(t *testing.T) {
	if _, err := spyddb.Open("spyddb://u:p@127.0.0.1:5433/db?tls=invalid"); err == nil {
		t.Fatal("expected error for invalid tls query value")
	}
	if _, err := spyddb.Open("spyddb://u:p@127.0.0.1:5433/db?tls=true&ca=/nonexistent/ca.crt"); err == nil {
		t.Fatal("expected error for missing CA certificate file")
	}
	if _, err := spyddb.Open("spyddb://u:p@127.0.0.1:5433/db?tls=false&ca=/some/ca.crt"); err == nil {
		t.Fatal("expected error for ca combined with tls=false")
	}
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
	t.Cleanup(func() { _, _ = client.Exec(ctx, "drop collection if exists go_probe") })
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
	t.Cleanup(func() { _, _ = client.Exec(ctx, "drop collection if exists go_params") })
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
	t.Cleanup(func() { _, _ = client.Exec(ctx, "drop collection if exists go_nulls") })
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
	pool, err := spyddb.NewPool(liveDSN(t), 4, 4)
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

func TestPreparedStatementsAndTransactions(t *testing.T) {
	client := open(t)
	ctx := context.Background()
	t.Cleanup(func() { _, _ = client.Exec(ctx, "drop collection if exists go_prep_tx") })
	_, _ = client.Exec(ctx, "drop collection if exists go_prep_tx")
	if _, err := client.Exec(ctx, "create collection go_prep_tx { id: u64 primary, label: text }"); err != nil {
		t.Fatalf("create: %v", err)
	}
	stmt, err := client.Prepare(ctx, "go_prep_tx | insert [{ id: $1, label: $2 }]")
	if err != nil {
		t.Fatalf("prepare insert: %v", err)
	}
	if stmt.ReadOnly {
		t.Fatal("insert prepared statement reported ReadOnly=true")
	}
	if _, err := client.ExecPrepared(ctx, stmt, uint64(1), "alpha"); err != nil {
		t.Fatalf("exec prepared: %v", err)
	}
	readStmt, err := client.Prepare(ctx, "go_prep_tx | where id == $1 | pick id, label")
	if err != nil {
		t.Fatalf("prepare read: %v", err)
	}
	rows, err := client.QueryPrepared(ctx, readStmt, uint64(1))
	if err != nil || len(rows) != 1 {
		t.Fatalf("query prepared: rows=%v err=%v", rows, err)
	}
	if label, ok := rows[0].ValueOf("label").AsString(); !ok || label != "alpha" {
		t.Fatalf("label = %q, want alpha", label)
	}
	if closed, err := client.ClosePrepared(ctx, readStmt); err != nil || !closed {
		t.Fatalf("close prepared: closed=%v err=%v", closed, err)
	}

	if err := client.Begin(ctx); err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := client.Exec(ctx, "go_prep_tx | insert [{ id: 2, label: \"rolled\" }]"); err != nil {
		t.Fatalf("tx insert: %v", err)
	}
	if err := client.Rollback(ctx); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if rows, err := client.Query(ctx, "go_prep_tx | pick id"); err != nil || len(rows) != 1 {
		t.Fatalf("after rollback rows=%d err=%v, want 1", len(rows), err)
	}

	if err := client.Begin(ctx); err != nil {
		t.Fatalf("begin 2: %v", err)
	}
	if _, err := client.Exec(ctx, "go_prep_tx | insert [{ id: 3, label: \"kept\" }]"); err != nil {
		t.Fatalf("tx insert 2: %v", err)
	}
	if err := client.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if rows, err := client.Query(ctx, "go_prep_tx | pick id"); err != nil || len(rows) != 2 {
		t.Fatalf("after commit rows=%d err=%v, want 2", len(rows), err)
	}
}
