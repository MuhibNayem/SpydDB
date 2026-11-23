<?php

/**
 * The PHP driver against a running server.
 *
 * The address comes from SONICDB_ADDRESS and the token from SONICDB_TOKEN. A
 * run without them prints SKIP and exits 0.
 */

declare(strict_types=1);

require_once __DIR__ . '/../src/Client.php';

use SonicDB\Client;
use SonicDB\Error;

$failures = 0;
$checks = 0;

function check(bool $condition, string $what): void
{
    global $failures, $checks;
    $checks++;
    if (!$condition) {
        $failures++;
        echo "FAIL {$what}\n";
    }
}

function check_text(?string $actual, string $expected, string $what): void
{
    global $failures, $checks;
    $checks++;
    if ($actual !== $expected) {
        $failures++;
        echo "FAIL {$what}: expected `{$expected}`, got `" . ($actual ?? '(null)') . "`\n";
    }
}

$address = getenv('SONICDB_ADDRESS');
if ($address === false || $address === '') {
    echo "SKIP: SONICDB_ADDRESS is not set\n";
    exit(0);
}
$token = getenv('SONICDB_TOKEN') ?: 'php-token';
$dsn = "sonicdb://bench:{$token}@{$address}/bench";

try {
    $client = new Client($dsn, 10000);
    check(true, 'the connection opened');
    $client->ping();
    check(true, 'the server answers a ping');

    $client->execute('drop collection if exists php_probe');
    $client->execute(
        'create collection php_probe { id: u64 primary, name: text, score: f64, ok: bool }'
    );
    check(
        $client->execute(
            'php_probe | insert [{ id: 18446744073709551000, name: "one", score: 1.5, ok: true }]'
        ) === 1,
        'one row is inserted'
    );

    $result = $client->query('php_probe | pick id, name, score, ok');
    check(count($result) === 1, 'the result has one row');
    check(count($result->columnNames) === 4, 'the result has four columns');
    check_text($result->columnNames[0], 'id', 'the first column is id');

    // A u64 above PHP_INT_MAX must survive as its digits. A float would have
    // rounded it, which is why the body is decoded with JSON_BIGINT_AS_STRING.
    $id = $result->first()->at(0);
    check_text($id->kind, 'U64', 'id is a U64');
    check_text($id->text(), '18446744073709551000', 'the large u64 survived');
    check($id->int() === null, 'it does not fit a PHP int, and says so');
    check_text($result->first()->name->text(), 'one', 'the name is one by name');
    check_text($result->first()->at(2)->kind, 'F64', 'score is an F64');
    check($result->first()->at(2)->float() === 1.5, 'the score is 1.5');
    check($result->first()->at(3)->bool() === true, 'ok is true');

    // A timestamp is microseconds since the epoch.
    $client->execute('drop collection if exists php_times');
    $client->execute('create collection php_times { id: u64 primary, at: timestamp }');
    $client->execute('php_times | insert [{ id: 1, at: "2026-01-02T03:04:05Z" }]');
    $at = $client->query('php_times | pick at')->first()->at(0);
    check($at->kind === 'Timestamp', 'the value is a timestamp');
    $when = $at->dateTime();
    check($when !== null && $when->format('Y-m-d H:i:s') === '2026-01-02 03:04:05', 'the time reads');

    // A null is null, not the empty string.
    $client->execute('drop collection if exists php_nulls');
    $client->execute('create collection php_nulls { id: u64 primary, note: text }');
    $client->execute('php_nulls | insert [{ id: 1, note: null }]');
    $note = $client->query('php_nulls | pick note')->first()->at(0);
    check($note->isNull(), 'the null survived');
    check($note->string() === null, 'and does not read as a string');

    // A bound parameter.
    $client->execute('drop collection if exists php_params');
    $client->execute('create collection php_params { id: u64 primary, label: text }');
    check(
        $client->execute('php_params | insert [{ id: $1, label: $2 }]', [1, 'one']) === 1,
        'a row with two parameters is inserted'
    );
    $found = $client->query('php_params | where label == $1 | pick label', ['one']);
    check(count($found) === 1, 'the parameter selected the row');
    check_text($found->first()->at(0)->text(), 'one', 'the label is one');

    // An aggregate answers one value.
    $count = $client->query('php_params | agg count() as n')->scalar();
    check($count !== null && $count->int() === 1, 'the count is one');

    // A failure is an exception rather than an empty result.
    $threw = false;
    try {
        $client->query('select absent from nowhere');
    } catch (Error) {
        $threw = true;
    }
    check($threw, 'a bad statement throws');

    // The pool reuses a connection.
    $pool = new SonicDB\Pool($dsn, 4, 2);
    for ($index = 0; $index < 5; $index++) {
        $pool->query('system | stats catalog');
    }
    check($pool->idleCount() === 1, 'the pool kept one idle connection');

    // A connection string is read the way it is written.
    $options = Client::parseDsn('sonicdb://bench:secret@10.0.0.1:6000/bench');
    check($options['host'] === '10.0.0.1', 'the host is read');
    check($options['port'] === 6000, 'the port is read');
    check($options['user'] === 'bench', 'the user is read');
    check($options['password'] === 'secret', 'the password is read');
    check($options['database'] === 'bench', 'the database is read');
    $tokenOnly = Client::parseDsn('sonicdb://abc123@127.0.0.1/db');
    check($tokenOnly['user'] === '' && $tokenOnly['password'] === 'abc123', 'a token has no user');
    check($tokenOnly['port'] === 5433, 'the port defaults');
} catch (Error $error) {
    echo 'FAIL open: ' . $error->getMessage() . "\n";
    exit(1);
}

echo "{$checks} checks, {$failures} failed\n";
exit($failures === 0 ? 0 : 1);
