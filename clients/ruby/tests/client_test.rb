# The Ruby driver against a running server.
#
# The address comes from SONICDB_ADDRESS and the token from SONICDB_TOKEN. A
# run without them prints SKIP and exits 0.

$LOAD_PATH.unshift(File.expand_path("../lib", __dir__))
require "sonicdb"

$failures = 0
$checks = 0

def check(condition, what)
  $checks += 1
  return if condition

  $failures += 1
  puts "FAIL #{what}"
end

def check_text(actual, expected, what)
  $checks += 1
  return if actual == expected

  $failures += 1
  puts "FAIL #{what}: expected `#{expected}`, got `#{actual.inspect}`"
end

address = ENV["SONICDB_ADDRESS"]
if address.nil? || address.empty?
  puts "SKIP: SONICDB_ADDRESS is not set"
  exit 0
end
token = ENV["SONICDB_TOKEN"] || "ruby-token"
dsn = "sonicdb://bench:#{token}@#{address}/bench"

begin
  client = SonicDB::Client.new(dsn, timeout: 10)
  check(true, "the connection opened")
  client.ping
  check(true, "the server answers a ping")

  client.execute("drop collection if exists ruby_probe")
  client.execute("create collection ruby_probe { id: u64 primary, name: text, score: f64, ok: bool }")
  check(
    client.execute(
      'ruby_probe | insert [{ id: 18446744073709551000, name: "one", score: 1.5, ok: true }]'
    ) == 1,
    "one row is inserted"
  )

  result = client.query("ruby_probe | pick id, name, score, ok")
  check(result.size == 1, "the result has one row")
  check(result.column_names.size == 4, "the result has four columns")
  check_text(result.column_names[0], "id", "the first column is id")

  # A u64 above 2^63 must survive. Ruby's Integer is arbitrary precision, so the
  # digits are exact rather than rounded through a float.
  id = result.first[0]
  check_text(id.kind, "U64", "id is a U64")
  check_text(id.text, "18446744073709551000", "the large u64 survived")
  check(id.to_i == 18_446_744_073_709_551_000, "the value reads as an exact Integer")
  check_text(result.first["name"].text, "one", "the name is found by name")
  check_text(result.first[2].kind, "F64", "score is an F64")
  check(result.first[2].to_f == 1.5, "the score is 1.5")
  check(result.first[3].to_bool == true, "ok is true")

  # A timestamp is microseconds since the epoch.
  client.execute("drop collection if exists ruby_times")
  client.execute("create collection ruby_times { id: u64 primary, at: timestamp }")
  client.execute('ruby_times | insert [{ id: 1, at: "2026-01-02T03:04:05Z" }]')
  at = client.query("ruby_times | pick at").first[0]
  check_text(at.kind, "Timestamp", "the value is a timestamp")
  when_time = at.to_time
  check(!when_time.nil? && when_time.strftime("%Y-%m-%d %H:%M:%S") == "2026-01-02 03:04:05",
        "the time reads")

  # A null is null, not the empty string.
  client.execute("drop collection if exists ruby_nulls")
  client.execute("create collection ruby_nulls { id: u64 primary, note: text }")
  client.execute("ruby_nulls | insert [{ id: 1, note: null }]")
  note = client.query("ruby_nulls | pick note").first[0]
  check(note.null?, "the null survived")
  check(note.to_i.nil?, "and does not read as a number")

  # A bound parameter.
  client.execute("drop collection if exists ruby_params")
  client.execute("create collection ruby_params { id: u64 primary, label: text }")
  check(
    client.execute('ruby_params | insert [{ id: $1, label: $2 }]', [1, "one"]) == 1,
    "a row with two parameters is inserted"
  )
  found = client.query("ruby_params | where label == $1 | pick label", ["one"])
  check(found.size == 1, "the parameter selected the row")
  check_text(found.first[0].text, "one", "the label is one")

  # An aggregate answers one value.
  count = client.query("ruby_params | agg count() as n").scalar
  check(!count.nil? && count.to_i == 1, "the count is one")

  # A failure raises rather than answering an empty result.
  raised = false
  begin
    client.query("select absent from nowhere")
  rescue SonicDB::Error
    raised = true
  end
  check(raised, "a bad statement raises")

  # The pool reuses a connection.
  pool = SonicDB::Pool.new(dsn, max_open: 4, max_idle: 2)
  5.times { pool.query("system | stats catalog") }
  check(pool.idle_count == 1, "the pool kept one idle connection")
  check(pool.open_count == 1, "and opened one connection for five calls")
  pool.close

  # A connection string is read the way it is written.
  options = SonicDB::Client.parse_dsn("sonicdb://bench:secret@10.0.0.1:6000/bench")
  check_text(options[:host], "10.0.0.1", "the host is read")
  check(options[:port] == 6000, "the port is read")
  check_text(options[:user], "bench", "the user is read")
  check_text(options[:password], "secret", "the password is read")
  check_text(options[:database], "bench", "the database is read")
  token_only = SonicDB::Client.parse_dsn("sonicdb://abc123@127.0.0.1/db")
  check(token_only[:user].empty? && token_only[:password] == "abc123", "a token has no user")
  check(token_only[:port] == 5433, "the port defaults")

  client.close
rescue SonicDB::Error => error
  puts "FAIL open: #{error.message}"
  exit 1
end

puts "#{$checks} checks, #{$failures} failed"
exit($failures.zero? ? 0 : 1)
