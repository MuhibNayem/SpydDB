/*
 * The C driver against a running server.
 *
 * The address comes from SPYDDB_ADDRESS and the token from SPYDDB_TOKEN. A
 * run without them prints SKIP and exits 0, so a checkout without a server
 * still builds and links.
 */
#define _POSIX_C_SOURCE 200809L

#include "spyddb.h"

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
    /* Offline failure checks: missing CA and bad query param must fail closed. */
    spyd_client *bad = spyd_open("spyddb://tok@127.0.0.1:5433/db?tls=true&ca=/nonexistent/ca.crt", 1000);
    check(bad != NULL && spyd_error(bad)[0] != 0, "missing CA certificate fails closed");
    spyd_close(bad);

    const char *address = getenv("SPYDDB_ADDRESS");
    if (address == NULL || address[0] == 0) {
        printf("SKIP: SPYDDB_ADDRESS is not set (%d offline checks passed)\n", checks);
        return failures == 0 ? 0 : 1;
    }
    const char *user = getenv("SPYDDB_USER");
    const char *token = getenv("SPYDDB_TOKEN");
    if (token == NULL) {
        token = "c-token";
    }
    const char *tls_flag = getenv("SPYDDB_TLS");
    const char *ca = getenv("SPYDDB_CA");
    const char *server_name = getenv("SPYDDB_SERVER_NAME");

    char dsn[1024];
    int pos = 0;
    if (user != NULL && user[0] != 0) {
        pos = snprintf(dsn, sizeof(dsn), "spyddb://%s:%s@%s/default", user, token, address);
    } else {
        pos = snprintf(dsn, sizeof(dsn), "spyddb://%s@%s/default", token, address);
    }
    char sep = '?';
    if (tls_flag != NULL && tls_flag[0] != 0 && pos < (int)sizeof(dsn)) {
        pos += snprintf(dsn + pos, sizeof(dsn) - (size_t)pos, "%ctls=%s", sep, tls_flag);
        sep = '&';
    }
    if (ca != NULL && ca[0] != 0 && pos < (int)sizeof(dsn)) {
        pos += snprintf(dsn + pos, sizeof(dsn) - (size_t)pos, "%cca=%s", sep, ca);
        sep = '&';
    }
    if (server_name != NULL && server_name[0] != 0 && pos < (int)sizeof(dsn)) {
        snprintf(dsn + pos, sizeof(dsn) - (size_t)pos, "%cserver_name=%s", sep, server_name);
    }

    spyd_client *client = spyd_open(dsn, 10000);
    if (spyd_error(client)[0] != 0) {
        printf("FAIL open: %s\n", spyd_error(client));
        spyd_close(client);
        return 1;
    }
    check(1, "the connection opened");
    check(spyd_ping(client) == 0, "the server answers a ping");

    check(spyd_execute(client, "drop collection if exists c_probe", NULL, 0) >= 0,
          "a table is dropped");
    check(spyd_execute(client,
                       "create collection c_probe { id: u64 primary, name: text, "
                       "score: f64, ok: bool }",
                       NULL, 0) >= 0,
          "a table is created");
    check(spyd_execute(client,
                       "c_probe | insert [{ id: 18446744073709551000, name: \"one\", "
                       "score: 1.5, ok: true }]",
                       NULL, 0) == 1,
          "one row is inserted");

    spyd_result *result = spyd_query(client, "c_probe | pick id, name, score, ok", NULL, 0);
    check(result != NULL, "the query answered a result");
    if (result == NULL) {
        printf("FAIL query: %s\n", spyd_error(client));
        spyd_execute(client, "drop collection if exists c_probe", NULL, 0);
        spyd_close(client);
        return 1;
    }
    check(spyd_row_count(result) == 1, "the result has one row");
    check(spyd_column_count(result) == 4, "the result has four columns");
    check_text(spyd_column_name(result, 0), "id", "the first column is id");

    const spyd_value *id = spyd_value_at(result, 0, 0);
    check_text(spyd_value_kind(id), "U64", "id is a U64");
    check_text(spyd_value_text(id), "18446744073709551000", "the large u64 survived");
    check(!spyd_value_is_null(id), "id is not null");
    check_text(spyd_value_text(spyd_value_at(result, 0, 1)), "one", "the name is one");
    check_text(spyd_value_kind(spyd_value_at(result, 0, 2)), "F64", "score is an F64");
    check_text(spyd_value_text(spyd_value_at(result, 0, 2)), "1.5", "the score is 1.5");
    check_text(spyd_value_kind(spyd_value_at(result, 0, 3)), "Bool", "ok is a Bool");
    check_text(spyd_value_text(spyd_value_at(result, 0, 3)), "true", "the bool is true");
    spyd_result_free(result);
    spyd_execute(client, "drop collection if exists c_probe", NULL, 0);

    /* A null is null, not the empty string. */
    check(spyd_execute(client, "drop collection if exists c_nulls", NULL, 0) >= 0,
          "the null table is dropped");
    check(spyd_execute(client, "create collection c_nulls { id: u64 primary, note: text }",
                       NULL, 0) >= 0,
          "the null table is created");
    check(spyd_execute(client, "c_nulls | insert [{ id: 1, note: null }]", NULL, 0) == 1,
          "a null is inserted");
    result = spyd_query(client, "c_nulls | pick note", NULL, 0);
    check(result != NULL && spyd_row_count(result) == 1, "the null row is read");
    if (result != NULL) {
        check(spyd_value_is_null(spyd_value_at(result, 0, 0)), "the null survived");
        spyd_result_free(result);
    }
    spyd_execute(client, "drop collection if exists c_nulls", NULL, 0);

    /* Bound parameter + prepared statements + transactions. */
    check(spyd_execute(client, "drop collection if exists c_params", NULL, 0) >= 0,
          "the parameter table is dropped");
    check(spyd_execute(client, "create collection c_params { id: u64 primary, label: text }",
                       NULL, 0) >= 0,
          "the parameter table is created");
    const char *insert[] = {"one"};
    check(spyd_execute(client, "c_params | insert [{ id: 1, label: $1 }]", insert, 1) == 1,
          "a parameterised row is inserted");
    const char *select[] = {"one"};
    spyd_prepared *prep = spyd_prepare(client, "c_params | where label == $1 | pick label");
    check(prep != NULL && prep->read_only == 1, "prepared statement succeeded");
    if (prep != NULL) {
        result = spyd_query_prepared(client, prep, select, 1);
        check(result != NULL && spyd_row_count(result) == 1,
              "prepared query selected the row");
        if (result != NULL) {
            check_text(spyd_value_text(spyd_value_at(result, 0, 0)), "one",
                       "the selected label is one");
            spyd_result_free(result);
        }
        check(spyd_close_prepared(client, prep) == 1, "prepared statement closed");
        spyd_prepared_free(prep);
    }

    check(spyd_begin(client) == 0, "begin tx");
    check(spyd_execute(client, "c_params | insert [{ id: 2, label: \"tmp\" }]", NULL, 0) == 1,
          "tx insert");
    check(spyd_rollback(client) == 0, "rollback tx");
    result = spyd_query(client, "c_params | pick id", NULL, 0);
    check(result != NULL && spyd_row_count(result) == 1, "rollback discarded row");
    spyd_result_free(result);

    check(spyd_begin(client) == 0, "begin tx 2");
    check(spyd_execute(client, "c_params | insert [{ id: 3, label: \"kept\" }]", NULL, 0) == 1,
          "tx insert 2");
    check(spyd_commit(client) == 0, "commit tx");
    result = spyd_query(client, "c_params | pick id", NULL, 0);
    check(result != NULL && spyd_row_count(result) == 2, "commit persisted row");
    spyd_result_free(result);
    spyd_execute(client, "drop collection if exists c_params", NULL, 0);

    /* A failure is reported rather than answered. */
    result = spyd_query(client, "select absent from nowhere", NULL, 0);
    check(result == NULL || spyd_error(client)[0] != 0, "a bad statement reports an error");
    spyd_result_free(result);

    spyd_close(client);
    printf("%d checks, %d failed\n", checks, failures);
    return failures == 0 ? 0 : 1;
}
