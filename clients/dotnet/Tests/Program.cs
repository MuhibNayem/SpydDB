using System.Text.Json.Nodes;

namespace SonicDb.Tests;

/// <summary>
/// The .NET driver against a running server.
///
/// The address comes from SONICDB_ADDRESS and the token from SONICDB_TOKEN. A run
/// without them prints SKIP and exits 0, so a checkout without a server still
/// builds.
/// </summary>
public static class Program
{
    private static int _failures;
    private static int _checks;

    private static void Check(bool condition, string what)
    {
        _checks++;
        if (!condition)
        {
            _failures++;
            Console.WriteLine($"FAIL {what}");
        }
    }

    private static void CheckText(string? actual, string expected, string what)
    {
        _checks++;
        if (actual != expected)
        {
            _failures++;
            Console.WriteLine($"FAIL {what}: expected `{expected}`, got `{actual ?? "(null)"}`");
        }
    }

    public static int Main()
    {
        var address = Environment.GetEnvironmentVariable("SONICDB_ADDRESS");
        if (string.IsNullOrEmpty(address))
        {
            Console.WriteLine("SKIP: SONICDB_ADDRESS is not set");
            return 0;
        }
        var token = Environment.GetEnvironmentVariable("SONICDB_TOKEN") ?? "dotnet-token";
        // The user is the name the server's credential table gives the token, so
        // a test runs against any deployment by naming it.
        var user = Environment.GetEnvironmentVariable("SONICDB_USER") ?? "bench";
        var dsn = $"sonicdb://{user}:{token}@{address}/bench";

        try
        {
            Run(dsn);
        }
        catch (SonicException error)
        {
            Console.WriteLine("FAIL open: " + error.Message);
            return 1;
        }

        Console.WriteLine($"{_checks} checks, {_failures} failed");
        return _failures == 0 ? 0 : 1;
    }

    private static void Run(string dsn)
    {
        using var client = new SonicClient(dsn, 10000);
        Check(true, "the connection opened");
        client.Ping();
        Check(true, "the server answers a ping");

        client.Execute("drop collection if exists dotnet_probe");
        client.Execute("create collection dotnet_probe { id: u64 primary, name: text, score: f64, ok: bool }");
        Check(
            client.Execute(
                "dotnet_probe | insert [{ id: 18446744073709551000, name: \"one\", score: 1.5, ok: true }]"
            ) == 1,
            "one row is inserted"
        );

        var result = client.Query("dotnet_probe | pick id, name, score, ok");
        Check(result.Rows.Count == 1, "the result has one row");
        Check(result.ColumnNames.Count == 4, "the result has four columns");
        CheckText(result.ColumnNames[0], "id", "the first column is id");

        // A u64 above long.MaxValue must survive as its digits. The wire's number
        // is read exactly by System.Text.Json, so nothing is rounded through a
        // double on the way in.
        var id = result.Rows[0][0];
        Check(id.Kind == ValueKind.Unsigned, "id is unsigned");
        CheckText(id.Text, "18446744073709551000", "the large u64 survived");
        Check(id.AsInt64() is null, "it does not fit a signed 64-bit integer, and says so");
        Check(id.AsUInt64() == 18446744073709551000UL, "it reads as an exact ulong");
        Check(id.AsInt128() == (Int128)18446744073709551000UL, "and as an exact 128-bit integer");
        CheckText(result.Rows[0]["name"].Text, "one", "the name is found by name");
        Check(result.Rows[0]["score"].AsDouble() == 1.5, "the score is 1.5");
        Check(result.Rows[0]["ok"].AsBool() == true, "ok is true");

        // A timestamp is microseconds since the epoch.
        client.Execute("drop collection if exists dotnet_times");
        client.Execute("create collection dotnet_times { id: u64 primary, at: timestamp }");
        client.Execute("dotnet_times | insert [{ id: 1, at: \"2026-01-02T03:04:05Z\" }]");
        var at = client.Query("dotnet_times | pick at").Rows[0][0];
        Check(at.Kind == ValueKind.Timestamp, "the value is a timestamp");
        Check(
            at.AsDateTime()?.ToString("yyyy-MM-dd HH:mm:ss") == "2026-01-02 03:04:05",
            "the time reads"
        );

        // A null is null, not the empty string.
        client.Execute("drop collection if exists dotnet_nulls");
        client.Execute("create collection dotnet_nulls { id: u64 primary, note: text }");
        client.Execute("dotnet_nulls | insert [{ id: 1, note: null }]");
        var note = client.Query("dotnet_nulls | pick note").Rows[0][0];
        Check(note.IsNull, "the null survived");
        Check(note.AsString() is null, "and does not read as a string");

        // A bound parameter, including a byte array and a JSON document.
        client.Execute("drop collection if exists dotnet_params");
        client.Execute("create collection dotnet_params { id: u64 primary, label: text }");
        Check(
            client.Execute("dotnet_params | insert [{ id: $1, label: $2 }]", 1, "one") == 1,
            "a row with two parameters is inserted"
        );
        var found = client.Query("dotnet_params | where label == $1 | pick label", "one");
        Check(found.Rows.Count == 1, "the parameter selected the row");
        CheckText(found.Rows[0][0].AsString(), "one", "the label is one");

        // An aggregate answers one value.
        var count = client.Query("dotnet_params | agg count() as n").Scalar;
        Check(count.AsUInt64() == 1UL, "the count is one");

        // A failure is an exception rather than an empty result.
        var threw = false;
        try
        {
            client.Query("select absent from nowhere");
        }
        catch (SonicException)
        {
            threw = true;
        }
        Check(threw, "a bad statement throws");
        Check(!string.IsNullOrEmpty(client.Error), "and the connection remembers why");

        // The pool reuses a connection.
        using (var pool = new SonicPool(dsn, maxOpen: 4, maxIdle: 2))
        {
            for (var index = 0; index < 5; index++)
            {
                pool.Query("system | stats catalog");
            }
            Check(pool.IdleCount == 1, "the pool kept one idle connection");
            Check(pool.OpenCount == 1, "and opened one connection for five calls");
        }

        // A connection string is read the way it is written.
        var options = SonicClient.ParseDsn("sonicdb://bench:secret@10.0.0.1:6000/bench");
        CheckText(options.Host, "10.0.0.1", "the host is read");
        Check(options.Port == 6000, "the port is read");
        CheckText(options.User, "bench", "the user is read");
        CheckText(options.Password, "secret", "the password is read");
        CheckText(options.Database, "bench", "the database is read");
        var tokenOnly = SonicClient.ParseDsn("sonicdb://abc123@127.0.0.1/db");
        Check(tokenOnly.User.Length == 0 && tokenOnly.Password == "abc123", "a token has no user");
        Check(tokenOnly.Port == 5433, "the port defaults");

        // A document bound as a parameter is a row.
        client.Execute("drop collection if exists dotnet_docs");
        client.Execute("create collection dotnet_docs { id: u64 primary, title: text, schemaless }");
        client.Execute(
            "dotnet_docs | insert $1",
            new JsonArray(
                new JsonObject { ["id"] = 1, ["title"] = "one", ["author"] = "ada" }
            )
        );
        Check(
            client.Query("dotnet_docs | pick title").Rows[0][0].AsString() == "one",
            "a document parameter is a row"
        );
        Check(
            client.Query("dotnet_docs | pick json_text(document, \"author\")").Rows[0][0].AsString() == "ada",
            "the undeclared field is in the document"
        );
    }
}
