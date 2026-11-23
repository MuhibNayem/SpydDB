// The C++ driver against a running server.
//
// The address comes from SONICDB_ADDRESS and the token from SONICDB_TOKEN. A
// run without them prints SKIP and exits 0, so a checkout without a server
// still builds and links.

#include "sonicdb.hpp"

#include <cstdlib>
#include <iostream>
#include <string>

static int failures = 0;
static int checks = 0;

static void check(bool condition, const std::string &what) {
    checks++;
    if (!condition) {
        failures++;
        std::cout << "FAIL " << what << "\n";
    }
}

static void check_text(const std::string &actual, const std::string &expected,
                       const std::string &what) {
    checks++;
    if (actual != expected) {
        failures++;
        std::cout << "FAIL " << what << ": expected `" << expected << "`, got `" << actual
                  << "`\n";
    }
}

int main() {
    const char *address = std::getenv("SONICDB_ADDRESS");
    if (address == nullptr) {
        std::cout << "SKIP: SONICDB_ADDRESS is not set\n";
        return 0;
    }
    const char *token = std::getenv("SONICDB_TOKEN");
    if (token == nullptr) {
        token = "cpp-token";
    }
    const std::string dsn = std::string("sonicdb://bench:") + token + "@" + address + "/bench";

    try {
        sonicdb::Client client(dsn, 10000);
        check(true, "the connection opened");
        client.ping();
        check(true, "the server answers a ping");

        client.execute("drop collection if exists cpp_probe");
        client.execute(
            "create collection cpp_probe { id: u64 primary, name: text, score: f64, ok: bool }");
        check(client.execute(
                  "cpp_probe | insert [{ id: 18446744073709551000, name: \"one\", "
                  "score: 1.5, ok: true }]") == 1,
              "one row is inserted");

        auto result = client.query("cpp_probe | pick id, name, score, ok");
        check(result.row_count() == 1, "the result has one row");
        check(result.column_count() == 4, "the result has four columns");
        check_text(result.column_name(0), "id", "the first column is id");

        // A u64 above MaxInt64 must survive, which is why the driver keeps the
        // engine's own digits.
        auto id = result[0][0];
        check_text(id.kind(), "U64", "id is a U64");
        check_text(id.text(), "18446744073709551000", "the large u64 survived");
        auto wide = id.as_uint64();
        check(wide.has_value() && *wide == 18446744073709551000ULL, "the value reads as uint64");
        check(!id.as_int64().has_value(), "it does not fit an int64, and says so");
        check_text(result[0][1].text(), "one", "the name is one");
        check_text(result[0][2].kind(), "F64", "score is an F64");
        check(result[0][3].as_bool().value_or(false), "ok is true");

        // A column by name is the accessor a caller writes.
        check_text(result[0]["name"].text(), "one", "the name is found by name");

        // A null is null, not the empty string.
        client.execute("drop collection if exists cpp_nulls");
        client.execute("create collection cpp_nulls { id: u64 primary, note: text }");
        client.execute("cpp_nulls | insert [{ id: 1, note: null }]");
        auto nulls = client.query("cpp_nulls | pick note");
        check(nulls.row_count() == 1, "the null row is read");
        check(nulls[0][0].is_null(), "the null survived");
        check(!nulls[0][0].as_string().has_value(), "and does not read as a string");

        // Range-for over the rows.
        client.execute("drop collection if exists cpp_many");
        client.execute("create collection cpp_many { id: u64 primary }");
        client.execute("cpp_many | insert [{ id: 1 }, { id: 2 }, { id: 3 }]");
        auto many = client.query("cpp_many | sort id | pick id");
        std::uint64_t total = 0;
        std::size_t seen = 0;
        for (const auto &row : many) {
            total += row[0].as_uint64().value_or(0);
            seen++;
        }
        check(seen == 3, "the range-for saw three rows");
        check(total == 6, "the ids are one, two and three");

        // A failure is an exception rather than an empty result.
        bool threw = false;
        try {
            client.query("select absent from nowhere");
        } catch (const sonicdb::Error &) {
            threw = true;
        }
        check(threw, "a bad statement throws");

        // A moved-from result is safe to destroy.
        sonicdb::Result moved = std::move(many);
        check(moved.row_count() == 3, "a moved result keeps its rows");
    } catch (const sonicdb::Error &error) {
        std::cout << "FAIL open: " << error.what() << "\n";
        return 1;
    }

    std::cout << checks << " checks, " << failures << " failed\n";
    return failures == 0 ? 0 : 1;
}
