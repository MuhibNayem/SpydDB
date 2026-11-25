/*
 * The official C driver for SpydDB.
 *
 * It speaks SpydWire v2 (`SPD2` canonical big-endian binary fast path) with
 * transparent `SPD1` JSON fallback, TCP_NODELAY, coalesced single-buffer
 * writes, 64 KiB buffered reads, OpenSSL TLS 1.2+ with CA & hostname
 * verification, prepared statements, and interactive transactions.
 */
#ifndef SPYD_CLIENT_C
#define SPYD_CLIENT_C

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define SPYD_MAGIC "SPD1"
#define SPYD_MAGIC_V2 "SPD2"
#define SPYD_HEADER_BYTES 12
#define SPYD_DEFAULT_PORT 5433
#define SPYD_DEFAULT_MAX_FRAME (64u * 1024u * 1024u)

typedef enum {
    SPYD_OK = 0,
    SPYD_ERR_CONNECT = 1,
    SPYD_ERR_IO = 2,
    SPYD_ERR_AUTH = 3,
    SPYD_ERR_QUERY = 4,
    SPYD_ERR_PROTOCOL = 5,
    SPYD_ERR_NOMEM = 6
} spyd_status;

typedef struct {
    char *kind;
    char *text;
    int is_null;
} spyd_value;

typedef struct {
    char *name;
    char *data_type;
} spyd_column;

typedef struct {
    spyd_column *columns;
    size_t column_count;
    spyd_value **rows;
    size_t row_count;
    size_t *row_widths;
    uint64_t affected;
    char *message;
} spyd_result;

typedef struct {
    uint64_t id;
    int read_only;
    spyd_column *columns;
    size_t column_count;
} spyd_prepared;

typedef struct spyd_client spyd_client;

/* The last error on a client, or on a failed open when `client` is NULL. */
const char *spyd_error(const spyd_client *client);

/* Open a connection. `timeout_ms` of 0 means no limit. */
spyd_client *spyd_open(const char *dsn, int timeout_ms);

/* Close it and free all socket/TLS resources. */
void spyd_close(spyd_client *client);

/* Run a statement with `count` text parameters, which are bound as text. */
spyd_result *spyd_query(spyd_client *client, const char *sql,
                        const char *const *parameters, size_t count);

/* Run a statement that answers no rows, answering the affected count, or -1. */
int64_t spyd_execute(spyd_client *client, const char *sql,
                     const char *const *parameters, size_t count);

/* Prepare a statement on the server and return its handle, or NULL on error. */
spyd_prepared *spyd_prepare(spyd_client *client, const char *sql);
void spyd_prepared_free(spyd_prepared *stmt);

/* Execute a prepared statement and return its result, or NULL on error. */
spyd_result *spyd_query_prepared(spyd_client *client, const spyd_prepared *stmt,
                                 const char *const *parameters, size_t count);

/* Execute a prepared write statement and return affected rows, or -1 on error. */
int64_t spyd_execute_prepared(spyd_client *client, const spyd_prepared *stmt,
                              const char *const *parameters, size_t count);

/* Release a prepared statement on the server (1 closed, 0 absent, -1 error). */
int spyd_close_prepared(spyd_client *client, const spyd_prepared *stmt);

/* Select the active database on this connection (0 on success, -1 on error). */
int spyd_use_database(spyd_client *client, const char *database);

/* Interactive transaction control (0 on success, -1 on error). */
int spyd_begin(spyd_client *client);
int spyd_commit(spyd_client *client);
int spyd_rollback(spyd_client *client);

/* Check that the server is alive (0 on success, -1 on error). */
int spyd_ping(spyd_client *client);

/* Cancel an active query (1 if found, 0 if not, -1 on error). */
int spyd_cancel(spyd_client *client, uint64_t query_id);

void spyd_result_free(spyd_result *result);
size_t spyd_row_count(const spyd_result *result);
size_t spyd_column_count(const spyd_result *result);
const char *spyd_column_name(const spyd_result *result, size_t column);
const char *spyd_column_type(const spyd_result *result, size_t column);
const spyd_value *spyd_value_at(const spyd_result *result, size_t row,
                                  size_t column);
const char *spyd_value_kind(const spyd_value *value);
const char *spyd_value_text(const spyd_value *value);
int spyd_value_is_null(const spyd_value *value);
uint64_t spyd_affected(const spyd_result *result);

#ifdef __cplusplus
}
#endif

#endif /* SPYD_CLIENT_C */
