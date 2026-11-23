/*
 * The C driver against a running server.
 *
 * The address comes from SONICDB_ADDRESS and the token from SONICDB_TOKEN. A
 * run without them prints SKIP and exits 0, so a checkout without a server
 * still builds and links.
 */
#define _POSIX_C_SOURCE 200809L

#include "sonicdb.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int failures = 0;
static int checks = 0;

static void check(int condition, const char *what) {
    checks++;
    if (!condition) {
        failures++;
        printf("FAIL %s\n", what);
    }
}

static void check_text(const char *actual, const char *expected, const char *what) {
    checks++;
    if (actual == NULL || strcmp(actual, expected) != 0) {
        failures++;
        printf("FAIL %s: expected `%s`, got `%s`\n", what, expected,
               actual == NULL ? "(null)" : actual);
    }
}

int main(void) {
    const char *address = getenv("SONICDB_ADDRESS");
    if (address == NULL) {
        printf("SKIP: SONICDB_ADDRESS is not set\n");
        return 0;
    }
    const char *token = getenv("SONICDB_TOKEN");
    if (token == NULL) {
        token = "c-token";
    }
    char dsn[512];
    snprintf(dsn, sizeof(dsn), "sonicdb://bench:%s@%s/bench", token, address);

    sonic_client *client = sonic_open(dsn, 10000);
    if (sonic_error(client)[0] != 0) {
        printf("FAIL open: %s\n", sonic_error(client));
        sonic_close(client);
        return 1;
    }
    check(1, "the connection opened");
    check(sonic_ping(client) == 0, "the server answers a ping");

    check(sonic_execute(client, "drop collection if exists c_probe", NULL, 0) >= 0,
          "a table is dropped");
    check(sonic_execute(client,
                        "create collection c_probe { id: u64 primary, name: text, "
                        "score: f64, ok: bool }",
                        NULL, 0) >= 0,
          "a table is created");
    check(sonic_execute(client,
                        "c_probe | insert [{ id: 18446744073709551000, name: \"one\", "
                        "score: 1.5, ok: true }]",
                        NULL, 0) == 1,
          "one row is inserted");

    sonic_result *result = sonic_query(client, "c_probe | pick id, name, score, ok", NULL, 0);
    check(result != NULL, "the query answered a result");
    if (result == NULL) {
        printf("FAIL query: %s\n", sonic_error(client));
        sonic_close(client);
        return 1;
    }
    check(sonic_row_count(result) == 1, "the result has one row");
    check(sonic_column_count(result) == 4, "the result has four columns");
    check_text(sonic_column_name(result, 0), "id", "the first column is id");

    /* A u64 above MaxInt64 must survive, which is why the driver keeps the
     * engine's own digits rather than a double. */
    const sonic_value *id = sonic_value_at(result, 0, 0);
    check_text(sonic_value_kind(id), "U64", "id is a U64");
    check_text(sonic_value_text(id), "18446744073709551000", "the large u64 survived");
    check(!sonic_value_is_null(id), "id is not null");
    check_text(sonic_value_text(sonic_value_at(result, 0, 1)), "one", "the name is one");
    check_text(sonic_value_kind(sonic_value_at(result, 0, 2)), "F64", "score is an F64");
    check_text(sonic_value_text(sonic_value_at(result, 0, 2)), "1.5", "the score is 1.5");
    check_text(sonic_value_kind(sonic_value_at(result, 0, 3)), "Bool", "ok is a Bool");
    check_text(sonic_value_text(sonic_value_at(result, 0, 3)), "true", "the bool is true");
    sonic_result_free(result);

    /* A null is null, not the empty string. */
    check(sonic_execute(client, "drop collection if exists c_nulls", NULL, 0) >= 0,
          "the null table is dropped");
    check(sonic_execute(client, "create collection c_nulls { id: u64 primary, note: text }",
                        NULL, 0) >= 0,
          "the null table is created");
    check(sonic_execute(client, "c_nulls | insert [{ id: 1, note: null }]", NULL, 0) == 1,
          "a null is inserted");
    result = sonic_query(client, "c_nulls | pick note", NULL, 0);
    check(result != NULL && sonic_row_count(result) == 1, "the null row is read");
    if (result != NULL) {
        check(sonic_value_is_null(sonic_value_at(result, 0, 0)), "the null survived");
        sonic_result_free(result);
    }

    /* A bound parameter. */
    check(sonic_execute(client, "drop collection if exists c_params", NULL, 0) >= 0,
          "the parameter table is dropped");
    check(sonic_execute(client, "create collection c_params { id: u64 primary, label: text }",
                        NULL, 0) >= 0,
          "the parameter table is created");
    const char *insert[] = {"one"};
    check(sonic_execute(client, "c_params | insert [{ id: 1, label: $1 }]", insert, 1) == 1,
          "a parameterised row is inserted");
    const char *select[] = {"one"};
    result = sonic_query(client, "c_params | where label == $1 | pick label", select, 1);
    check(result != NULL && sonic_row_count(result) == 1,
          "a text parameter selects the row it was bound to");
    if (result != NULL) {
        check_text(sonic_value_text(sonic_value_at(result, 0, 0)), "one",
                   "the selected label is one");
        sonic_result_free(result);
    }

    /* A failure is reported rather than answered. */
    result = sonic_query(client, "select absent from nowhere", NULL, 0);
    check(result == NULL || sonic_error(client)[0] != 0, "a bad statement reports an error");
    sonic_result_free(result);

    sonic_close(client);
    printf("%d checks, %d failed\n", checks, failures);
    return failures == 0 ? 0 : 1;
}
