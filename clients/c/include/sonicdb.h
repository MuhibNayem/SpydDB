/*
 * The official C driver for SonicDB.
 *
 * It speaks the SonicWire frame protocol directly: a 12-byte header of magic,
 * body length and CRC32C, then a JSON body. There is no dependency beyond libc
 * and zlib-free CRC32C of its own, so a caller links one object file.
 *
 *   sonic_client *client = sonic_open("sonicdb://bench:token@127.0.0.1:5433/db", NULL);
 *   sonic_result *result = sonic_query(client, "users | pick id, name", NULL, 0);
 *   for (size_t row = 0; row < sonic_row_count(result); row++) {
 *       printf("%s\n", sonic_value_text(sonic_value_at(result, row, 1)));
 *   }
 *   sonic_result_free(result);
 *   sonic_close(client);
 *
 * The JSON is parsed by a small reader written here rather than a library: the
 * messages are one level of objects and arrays, and a driver that pulled in a
 * JSON library would be a driver a caller has to resolve a dependency for.
 */
#ifndef SONIC_CLIENT_C
#define SONIC_CLIENT_C

#include <arpa/inet.h>
#include <errno.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

/* The symbols are C, so a C++ caller must not mangle them. */
#ifdef __cplusplus
extern "C" {
#endif

#define SONIC_MAGIC "SNC1"
#define SONIC_HEADER_BYTES 12
#define SONIC_DEFAULT_PORT 5433
#define SONIC_DEFAULT_MAX_FRAME (8u * 1024u * 1024u)

/* What went wrong. */
typedef enum {
    SONIC_OK = 0,
    SONIC_ERR_CONNECT = 1,
    SONIC_ERR_IO = 2,
    SONIC_ERR_AUTH = 3,
    SONIC_ERR_QUERY = 4,
    SONIC_ERR_PROTOCOL = 5,
    SONIC_ERR_NOMEM = 6
} sonic_status;

/* One cell of a result. The type is the engine's name for it. */
typedef struct {
    char *kind;
    /* The decoded payload as text: a number's digits, a string's bytes, a
     * bool's "true"/"false", or an empty string for a null. */
    char *text;
    int is_null;
} sonic_value;

typedef struct {
    char *name;
    char *data_type;
} sonic_column;

typedef struct {
    sonic_column *columns;
    size_t column_count;
    sonic_value **rows; /* row_count rows of column_count values */
    size_t row_count;
    size_t *row_widths;
    uint64_t affected;
    char *message;
} sonic_result;

typedef struct sonic_client sonic_client;

/* The last error on a client, or on a failed open when `client` is NULL. */
const char *sonic_error(const sonic_client *client);

/* Open a connection. `timeout_ms` of 0 means no limit. */
sonic_client *sonic_open(const char *dsn, int timeout_ms);

/* Close it. */
void sonic_close(sonic_client *client);

/* Run a statement with `count` text parameters, which are bound as text. */
sonic_result *sonic_query(sonic_client *client, const char *sql,
                          const char *const *parameters, size_t count);

/* Run a statement that answers no rows, answering the affected count, or -1. */
int64_t sonic_execute(sonic_client *client, const char *sql,
                      const char *const *parameters, size_t count);

/* Check that the server is alive. */
int sonic_ping(sonic_client *client);

void sonic_result_free(sonic_result *result);
size_t sonic_row_count(const sonic_result *result);
size_t sonic_column_count(const sonic_result *result);
const char *sonic_column_name(const sonic_result *result, size_t column);
const char *sonic_column_type(const sonic_result *result, size_t column);
const sonic_value *sonic_value_at(const sonic_result *result, size_t row,
                                  size_t column);
const char *sonic_value_kind(const sonic_value *value);
const char *sonic_value_text(const sonic_value *value);
int sonic_value_is_null(const sonic_value *value);
uint64_t sonic_affected(const sonic_result *result);

#ifdef __cplusplus
}
#endif

#endif /* SONIC_CLIENT_C */
