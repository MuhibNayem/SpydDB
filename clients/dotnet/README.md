# The .NET driver

`SonicDb.Client` speaks SonicWire directly: a 12-byte header of magic, body
length and CRC32C, then a JSON body. It needs no native library, so
`dotnet add package SonicDb.Client` is the whole installation.

```csharp
using var client = new SonicClient("sonicdb://user:token@127.0.0.1:5433/bench");
foreach (var row in client.Query("users | where age > $1", 30).Rows)
{
    Console.WriteLine(row["name"].AsString());
}
```

## What it gets right

- **A value keeps the engine's type and its digits.** `SonicValue.Text` is always
  the engine's own text, and the typed accessors parse from it. A `u64` above
  2^53 comes back as `18446744073709551000`, reads as an exact `ulong` and an
  exact `Int128`, and answers `null` from `AsInt64()` rather than wrapping.
- **NULL is not the empty string.** `IsNull` is true and `AsString()` is null.
- **A failure throws.** `SonicException` carries the server's message, and
  `client.Error` remembers it.
- **A pool** for a caller that runs statements concurrently.

## Building and testing

    dotnet build clients/dotnet/SonicDb/SonicDb.csproj
    SONICDB_ADDRESS=127.0.0.1:5433 SONICDB_TOKEN=token dotnet run --project clients/dotnet/Tests

`SONICDB_USER` names the user the token belongs to (default `bench`). The tests
print `SKIP` and exit 0 when `SONICDB_ADDRESS` is unset, so a checkout without a
server still builds.

The .NET SDK is not usually installed. It can be unpacked without root:

    curl -sSL -o sdk.tar.gz https://dotnetcli.azureedge.net/dotnet/Sdk/8.0.404/dotnet-sdk-8.0.404-linux-x64.tar.gz
    mkdir -p .dotnet && tar -xzf sdk.tar.gz -C .dotnet
    DOTNET_BIN=$PWD/.dotnet/dotnet ./clients/run-tests.sh
