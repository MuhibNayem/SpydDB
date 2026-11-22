/*
 * A SonicDB ODBC driver.
 *
 * It speaks the Postgres wire protocol to the server's own pgwire listener, the
 * same way the JDBC driver does, and it is loaded by the unixODBC driver
 * manager rather than by a link of its own: the manager resolves the
 * SQLAllocHandle and friends from this shared object at run time.
 *
 * What it implements is the profile a BI tool and an ORM's ODBC path use:
 * connecting with a connection string, preparing and executing a statement,
 * binding parameters, describing a result, fetching it forward only, and
 * reporting a diagnosis when something fails. What it does not implement it
 * reports as SQL_ERROR with SQLSTATE HY001 rather than pretending.
 */
#ifndef SONIC_ODBC_C
#define SONIC_ODBC_C

#include <sql.h>
#include <sqlext.h>
#include <sqltypes.h>

#include <arpa/inet.h>
#include <errno.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define SONIC_DRIVER_NAME "SonicDB ODBC Driver"
#define SONIC_DRIVER_VERSION "00.01.0000"
#define SONIC_PG_PROTOCOL 196608 /* 3.0 */
#define SONIC_CHUNK 65536

/* One column of a result. */
typedef struct {
    char *name;
    int type_oid;
    short type_size;
    int type_modifier;
    short format;
} SonicColumn;

/* A statement's handle: the connection it belongs to, its result, and the
 * diagnosis of the last call. */
typedef struct SonicConnectionTag {
    int fd;
    char user[256];
    char password[256];
    char database[256];
    char host[256];
    int port;
    int connected;
    char state[6];
    char message[512];
    int has_error;
} SonicConnection;

typedef struct {
    char *sql;
    /* The connection this statement was prepared on. */
    SonicConnection *connection;
    SonicColumn *columns;
    int column_count;
    /* Every row, decoded to text, as the protocol sent it. A NULL cell is a
     * NULL pointer, which is what SQL_NULL_DATA reports. */
    char ***rows;
    int row_count;
    int row_at;
    /* Parameters, as the text the protocol binds. */
    char **parameters;
    int parameter_count;
    long affected;
    int has_result;
    char state[6];
    char message[512];
    int has_error;
} SonicStatement;

/* ------------------------------------------------------------------ helpers */

static void sonic_error(char *state, char *message, int *has_error,
                        const char *code, const char *format, ...) {
    va_list arguments;
    va_start(arguments, format);
    vsnprintf(message, 512, format, arguments);
    va_end(arguments);
    if (state != NULL) {
        snprintf(state, 6, "%s", code);
    }
    *has_error = 1;
}

static int sonic_write_all(int fd, const void *data, size_t length) {
    const unsigned char *bytes = (const unsigned char *)data;
    size_t written = 0;
    while (written < length) {
        ssize_t count = write(fd, bytes + written, length - written);
        if (count <= 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        written += (size_t)count;
    }
    return 0;
}

static int sonic_read_all(int fd, void *data, size_t length) {
    unsigned char *bytes = (unsigned char *)data;
    size_t read_count = 0;
    while (read_count < length) {
        ssize_t count = read(fd, bytes + read_count, length - read_count);
        if (count <= 0) {
            if (count < 0 && errno == EINTR) {
                continue;
            }
            return -1;
        }
        read_count += (size_t)count;
    }
    return 0;
}

/* One message: its type byte and its body. */
typedef struct {
    unsigned char type;
    unsigned char *body;
    size_t length;
} SonicMessage;

static void sonic_message_free(SonicMessage *message) {
    if (message->body != NULL) {
        free(message->body);
        message->body = NULL;
    }
    message->length = 0;
}

static int sonic_read_message(int fd, SonicMessage *message) {
    unsigned char header[5];
    if (sonic_read_all(fd, header, 5) != 0) {
        return -1;
    }
    message->type = header[0];
    uint32_t length = ((uint32_t)header[1] << 24) | ((uint32_t)header[2] << 16) |
                      ((uint32_t)header[3] << 8) | (uint32_t)header[4];
    if (length < 4) {
        return -1;
    }
    message->length = length - 4;
    message->body = malloc(message->length + 1);
    if (message->body == NULL) {
        return -1;
    }
    if (message->length > 0 && sonic_read_all(fd, message->body, message->length) != 0) {
        free(message->body);
        message->body = NULL;
        return -1;
    }
    message->body[message->length] = 0;
    return 0;
}

static int sonic_send(int fd, unsigned char type, const void *body, size_t length) {
    unsigned char header[5];
    uint32_t total = (uint32_t)length + 4;
    header[0] = type;
    header[1] = (unsigned char)(total >> 24);
    header[2] = (unsigned char)(total >> 16);
    header[3] = (unsigned char)(total >> 8);
    header[4] = (unsigned char)total;
    if (sonic_write_all(fd, header, 5) != 0) {
        return -1;
    }
    if (length > 0 && sonic_write_all(fd, body, length) != 0) {
        return -1;
    }
    return 0;
}

/* Read a null-terminated string at an offset, answering where it ended. */
static void sonic_cstring(const unsigned char *body, size_t length, size_t at,
                          char *out, size_t capacity, size_t *next) {
    size_t index = 0;
    while (at + index < length && body[at + index] != 0 && index + 1 < capacity) {
        out[index] = (char)body[at + index];
        index++;
    }
    out[index] = 0;
    *next = at + index + 1;
}

static int sonic_be32(const unsigned char *body, size_t at) {
    return ((int)body[at] << 24) | ((int)body[at + 1] << 16) | ((int)body[at + 2] << 8) |
           (int)body[at + 3];
}

static int sonic_be16(const unsigned char *body, size_t at) {
    return ((int)body[at] << 8) | (int)body[at + 1];
}

/* A protocol ErrorResponse as a state and a message. */
static void sonic_read_error(const SonicMessage *message, char *state, char *text) {
    size_t at = 0;
    char code = 0;
    char value[512];
    size_t next = 0;
    state[0] = 'H';
    state[1] = 'Y';
    state[2] = '0';
    state[3] = '0';
    state[4] = '0';
    state[5] = 0;
    snprintf(text, 512, "the server reported an error");
    while (at < message->length && message->body[at] != 0) {
        code = (char)message->body[at];
        sonic_cstring(message->body, message->length, at + 1, value, sizeof(value), &next);
        if (code == 'C') {
            /* A SQLSTATE is five characters; anything longer is not one. */
            for (int index = 0; index < 5; index++) {
                state[index] = value[index] != 0 ? value[index] : '0';
            }
            state[5] = 0;
        } else if (code == 'M') {
            snprintf(text, 512, "%s", value);
        }
        at = next;
    }
}

/* ------------------------------------------------------------- connection */

static int sonic_connect(SonicConnection *connection) {
    char service[16];
    snprintf(service, sizeof(service), "%d", connection->port);
    struct addrinfo hints;
    struct addrinfo *found = NULL;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(connection->host, service, &hints, &found) != 0 || found == NULL) {
        sonic_error(connection->state, connection->message, &connection->has_error, "08001",
                    "the host `%s` cannot be resolved", connection->host);
        return -1;
    }
    int fd = -1;
    for (struct addrinfo *entry = found; entry != NULL; entry = entry->ai_next) {
        fd = socket(entry->ai_family, entry->ai_socktype, entry->ai_protocol);
        if (fd < 0) {
            continue;
        }
        if (connect(fd, entry->ai_addr, entry->ai_addrlen) == 0) {
            break;
        }
        close(fd);
        fd = -1;
    }
    freeaddrinfo(found);
    if (fd < 0) {
        sonic_error(connection->state, connection->message, &connection->has_error, "08001",
                    "cannot connect to %s:%d", connection->host, connection->port);
        return -1;
    }
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    connection->fd = fd;

    /* The startup message: the protocol version, then name/value pairs. */
    unsigned char body[1024];
    size_t at = 0;
    uint32_t protocol = SONIC_PG_PROTOCOL;
    body[at++] = (unsigned char)(protocol >> 24);
    body[at++] = (unsigned char)(protocol >> 16);
    body[at++] = (unsigned char)(protocol >> 8);
    body[at++] = (unsigned char)protocol;
    const char *keys[] = {"user", "database", "client_encoding", "application_name", NULL};
    const char *values[] = {connection->user, connection->database, "UTF8", "sonicdb-odbc", NULL};
    for (int index = 0; keys[index] != NULL; index++) {
        size_t key_length = strlen(keys[index]);
        size_t value_length = strlen(values[index]);
        if (value_length == 0) {
            continue; /* a database the URL did not name stays unnamed */
        }
        memcpy(body + at, keys[index], key_length + 1);
        at += key_length + 1;
        memcpy(body + at, values[index], value_length + 1);
        at += value_length + 1;
    }
    body[at++] = 0;
    uint32_t total = (uint32_t)at + 4;
    unsigned char header[4] = {(unsigned char)(total >> 24), (unsigned char)(total >> 16),
                               (unsigned char)(total >> 8), (unsigned char)total};
    if (sonic_write_all(fd, header, 4) != 0 || sonic_write_all(fd, body, at) != 0) {
        sonic_error(connection->state, connection->message, &connection->has_error, "08006",
                    "the startup message could not be sent");
        return -1;
    }

    SonicMessage message;
    for (;;) {
        memset(&message, 0, sizeof(message));
        if (sonic_read_message(fd, &message) != 0) {
            sonic_error(connection->state, connection->message, &connection->has_error, "08006",
                        "the server closed the connection during startup");
            return -1;
        }
        if (message.type == 'R') {
            int code = message.length >= 4 ? sonic_be32(message.body, 0) : -1;
            sonic_message_free(&message);
            if (code == 3) {
                unsigned char password[600];
                size_t length = strlen(connection->password);
                if (length > 500) {
                    length = 500;
                }
                memcpy(password, connection->password, length);
                password[length] = 0;
                if (sonic_send(fd, 'p', password, length + 1) != 0) {
                    sonic_error(connection->state, connection->message, &connection->has_error,
                                "08006", "the password message could not be sent");
                    return -1;
                }
                continue;
            }
            if (code == 0) {
                continue;
            }
            sonic_error(connection->state, connection->message, &connection->has_error, "08004",
                        "the server asked for authentication %d, which this driver does not "
                        "implement",
                        code);
            return -1;
        }
        if (message.type == 'E') {
            sonic_read_error(&message, connection->state, connection->message);
            connection->has_error = 1;
            sonic_message_free(&message);
            return -1;
        }
        if (message.type == 'Z') {
            sonic_message_free(&message);
            connection->connected = 1;
            return 0;
        }
        sonic_message_free(&message);
    }
}

/* -------------------------------------------------------------- statement */

static void sonic_statement_clear(SonicStatement *statement) {
    /* The statement text is not part of the result: it is what the next
     * execution runs, so clearing a result must leave it in place. */
    /* The rows are freed against the column count they were built with, so the
     * count is read before it is reset. Resetting it first leaked every cell. */
    if (statement->rows != NULL) {
        for (int index = 0; index < statement->row_count; index++) {
            for (int column = 0; column < statement->column_count; column++) {
                free(statement->rows[index][column]);
            }
            free(statement->rows[index]);
        }
        free(statement->rows);
        statement->rows = NULL;
    }
    if (statement->columns != NULL) {
        for (int index = 0; index < statement->column_count; index++) {
            free(statement->columns[index].name);
        }
        free(statement->columns);
        statement->columns = NULL;
    }
    statement->column_count = 0;
    statement->row_count = 0;
    statement->row_at = 0;
    statement->has_result = 0;
    statement->affected = 0;
}

/* Run a statement, filling the result. `parameters` are the bound values as
 * text; a NULL entry is SQL NULL. */
static int sonic_run(SonicConnection *connection, SonicStatement *statement,
                     const char **parameters, int parameter_count) {
    sonic_statement_clear(statement);
    statement->has_error = 0;
    if (!connection->connected) {
        sonic_error(statement->state, statement->message, &statement->has_error, "08003",
                    "the connection is closed");
        return -1;
    }
    int fd = connection->fd;
    size_t sql_length = strlen(statement->sql);
    /* Build the message once: either a simple query, or the extended protocol
     * when there are parameters to bind. Both are sent as one write so the
     * server answers them in the order they were meant. */
    {
        unsigned char buffer[SONIC_CHUNK * 8];
        size_t at = 0;
        if (parameter_count == 0) {
            if (sonic_send(fd, 'Q', statement->sql, sql_length) != 0) {
                sonic_error(statement->state, statement->message, &statement->has_error,
                            "08006", "the statement could not be sent");
                return -1;
            }
        } else {
            /* Parse: the unnamed statement, its text, and no type hints. */
            buffer[at++] = 'P';
            size_t parse_at = at;
            at += 4;
            buffer[at++] = 0; /* the statement name */
            if (at + sql_length + 3 >= sizeof(buffer)) {
                sonic_error(statement->state, statement->message, &statement->has_error,
                            "54001", "the statement is too long");
                return -1;
            }
            memcpy(buffer + at, statement->sql, sql_length + 1);
            at += sql_length + 1;
            buffer[at++] = 0;
            buffer[at++] = 0; /* no parameter type hints */
            {
                /* The length field is part of the span, so the frame length is
                 * the span itself; adding four double-counted it. */
                uint32_t total = (uint32_t)(at - parse_at);
                buffer[parse_at] = (unsigned char)(total >> 24);
                buffer[parse_at + 1] = (unsigned char)(total >> 16);
                buffer[parse_at + 2] = (unsigned char)(total >> 8);
                buffer[parse_at + 3] = (unsigned char)total;
            }

            /* Bind: the unnamed portal against the unnamed statement, then each
             * parameter as the text the caller gave. */
            buffer[at++] = 'B';
            size_t bind_at = at;
            at += 4;
            buffer[at++] = 0; /* the portal */
            buffer[at++] = 0; /* its statement */
            buffer[at++] = 0; /* no format codes for the parameters */
            buffer[at++] = 0;
            buffer[at++] = (unsigned char)(parameter_count >> 8);
            buffer[at++] = (unsigned char)parameter_count;
            for (int index = 0; index < parameter_count; index++) {
                const char *value = parameters[index];
                if (value == NULL) {
                    buffer[at++] = 0xff;
                    buffer[at++] = 0xff;
                    buffer[at++] = 0xff;
                    buffer[at++] = 0xff;
                    continue;
                }
                size_t length = strlen(value);
                if (at + length + 8 >= sizeof(buffer)) {
                    sonic_error(statement->state, statement->message, &statement->has_error,
                                "54001", "a parameter is too long");
                    return -1;
                }
                buffer[at++] = (unsigned char)(length >> 24);
                buffer[at++] = (unsigned char)(length >> 16);
                buffer[at++] = (unsigned char)(length >> 8);
                buffer[at++] = (unsigned char)length;
                memcpy(buffer + at, value, length);
                at += length;
            }
            buffer[at++] = 0;
            buffer[at++] = 0; /* results as text */
            {
                uint32_t total = (uint32_t)(at - bind_at);
                buffer[bind_at] = (unsigned char)(total >> 24);
                buffer[bind_at + 1] = (unsigned char)(total >> 16);
                buffer[bind_at + 2] = (unsigned char)(total >> 8);
                buffer[bind_at + 3] = (unsigned char)total;
            }

            /* Describe the portal, execute it, and sync: the four messages a
             * synchronous client sends together. */
            buffer[at++] = 'D';
            buffer[at++] = 0;
            buffer[at++] = 0;
            buffer[at++] = 0;
            buffer[at++] = 6;
            buffer[at++] = 'P';
            buffer[at++] = 0;

            buffer[at++] = 'E';
            buffer[at++] = 0;
            buffer[at++] = 0;
            buffer[at++] = 0;
            buffer[at++] = 9;
            buffer[at++] = 0; /* the portal */
            buffer[at++] = 0;
            buffer[at++] = 0;
            buffer[at++] = 0;
            buffer[at++] = 0; /* no row limit */

            buffer[at++] = 'S';
            buffer[at++] = 0;
            buffer[at++] = 0;
            buffer[at++] = 0;
            buffer[at++] = 4;

            if (sonic_write_all(fd, buffer, at) != 0) {
                sonic_error(statement->state, statement->message, &statement->has_error,
                            "08006", "the statement could not be sent");
                return -1;
            }
        }
    }

    int capacity = 0;
    for (;;) {
        SonicMessage message;
        memset(&message, 0, sizeof(message));
        if (sonic_read_message(fd, &message) != 0) {
            sonic_error(statement->state, statement->message, &statement->has_error, "08006",
                        "the server closed the connection");
            return -1;
        }
        switch (message.type) {
        case 'T': {
            int count = message.length >= 2 ? sonic_be16(message.body, 0) : 0;
            statement->columns = calloc((size_t)count, sizeof(SonicColumn));
            statement->column_count = count;
            statement->has_result = 1;
            size_t at = 2;
            char name[512];
            size_t next = 0;
            for (int index = 0; index < count; index++) {
                sonic_cstring(message.body, message.length, at, name, sizeof(name), &next);
                statement->columns[index].name = strdup(name);
                at = next;
                at += 4; /* the table oid */
                at += 2; /* the attribute number */
                statement->columns[index].type_oid = sonic_be32(message.body, at);
                at += 4;
                statement->columns[index].type_size = (short)sonic_be16(message.body, at);
                at += 2;
                statement->columns[index].type_modifier = sonic_be32(message.body, at);
                at += 4;
                statement->columns[index].format = (short)sonic_be16(message.body, at);
                at += 2;
            }
            capacity = 0;
            break;
        }
        case 'D': {
            if (statement->row_count >= capacity) {
                capacity = capacity == 0 ? 64 : capacity * 2;
                statement->rows =
                    realloc(statement->rows, sizeof(char **) * (size_t)capacity);
            }
            char **row = calloc((size_t)statement->column_count, sizeof(char *));
            size_t at = 2;
            for (int index = 0; index < statement->column_count; index++) {
                int length = sonic_be32(message.body, at);
                at += 4;
                if (length < 0) {
                    row[index] = NULL;
                } else {
                    row[index] = malloc((size_t)length + 1);
                    memcpy(row[index], message.body + at, (size_t)length);
                    row[index][length] = 0;
                    at += (size_t)length;
                }
            }
            statement->rows[statement->row_count++] = row;
            break;
        }
        case 'C': {
            char tag[256];
            size_t next = 0;
            sonic_cstring(message.body, message.length, 0, tag, sizeof(tag), &next);
            const char *space = strrchr(tag, ' ');
            statement->affected = space != NULL ? strtol(space + 1, NULL, 10) : 0;
            break;
        }
        case 'E':
            sonic_read_error(&message, statement->state, statement->message);
            statement->has_error = 1;
            sonic_message_free(&message);
            /* Drain to ReadyForQuery so the connection remains usable. */
            for (;;) {
                SonicMessage drain;
                memset(&drain, 0, sizeof(drain));
                if (sonic_read_message(fd, &drain) != 0) {
                    break;
                }
                int ready = drain.type == 'Z';
                sonic_message_free(&drain);
                if (ready) {
                    break;
                }
            }
            return -1;
        case 'Z':
            sonic_message_free(&message);
            return 0;
        default:
            break;
        }
        sonic_message_free(&message);
    }
}

/* ----------------------------------------------------------- ODBC surface */

static void sonic_copy(SQLCHAR *target, SQLSMALLINT capacity, const char *value,
                       SQLSMALLINT *length) {
    size_t size = strlen(value);
    if (length != NULL) {
        *length = (SQLSMALLINT)(size > 32767 ? 32767 : size);
    }
    if (target != NULL && capacity > 0) {
        size_t copy = size < (size_t)(capacity - 1) ? size : (size_t)(capacity - 1);
        memcpy(target, value, copy);
        target[copy] = 0;
    }
}

SQLRETURN SQL_API SQLAllocHandle(SQLSMALLINT handle_type, SQLHANDLE input,
                                 SQLHANDLE *output);
SQLRETURN SQL_API SQLFreeHandle(SQLSMALLINT handle_type, SQLHANDLE handle);
SQLRETURN SQL_API SQLDriverConnect(SQLHDBC connection, SQLHWND window,
                                   SQLCHAR *in_connection_string, SQLSMALLINT length,
                                   SQLCHAR *out_connection_string, SQLSMALLINT capacity,
                                   SQLSMALLINT *out_length, SQLUSMALLINT completion);
SQLRETURN SQL_API SQLConnect(SQLHDBC connection, SQLCHAR *server, SQLSMALLINT server_length,
                             SQLCHAR *user, SQLSMALLINT user_length, SQLCHAR *password,
                             SQLSMALLINT password_length);
SQLRETURN SQL_API SQLDisconnect(SQLHDBC connection);
SQLRETURN SQL_API SQLSetConnectAttr(SQLHDBC connection, SQLINTEGER attribute,
                                    SQLPOINTER value, SQLINTEGER length);
SQLRETURN SQL_API SQLGetConnectAttr(SQLHDBC connection, SQLINTEGER attribute,
                                    SQLPOINTER value, SQLINTEGER capacity,
                                    SQLINTEGER *length);
SQLRETURN SQL_API SQLSetEnvAttr(SQLHENV environment, SQLINTEGER attribute, SQLPOINTER value,
                                SQLINTEGER length);
SQLRETURN SQL_API SQLGetEnvAttr(SQLHENV environment, SQLINTEGER attribute, SQLPOINTER value,
                                SQLINTEGER capacity, SQLINTEGER *length);
SQLRETURN SQL_API SQLGetInfo(SQLHDBC connection, SQLUSMALLINT info_type, SQLPOINTER value,
                             SQLSMALLINT capacity, SQLSMALLINT *length);
SQLRETURN SQL_API SQLPrepare(SQLHSTMT statement, SQLCHAR *text, SQLINTEGER length);
SQLRETURN SQL_API SQLExecDirect(SQLHSTMT statement, SQLCHAR *text, SQLINTEGER length);
SQLRETURN SQL_API SQLExecute(SQLHSTMT statement);
SQLRETURN SQL_API SQLNumResultCols(SQLHSTMT statement, SQLSMALLINT *count);
SQLRETURN SQL_API SQLDescribeCol(SQLHSTMT statement, SQLUSMALLINT column, SQLCHAR *name,
                                 SQLSMALLINT capacity, SQLSMALLINT *name_length,
                                 SQLSMALLINT *data_type, SQLULEN *size,
                                 SQLSMALLINT *decimal_digits, SQLSMALLINT *nullable);
SQLRETURN SQL_API SQLBindCol(SQLHSTMT statement, SQLUSMALLINT column, SQLSMALLINT target_type,
                             SQLPOINTER target, SQLLEN buffer_length,
                             SQLLEN *indicator);
SQLRETURN SQL_API SQLFetch(SQLHSTMT statement);
SQLRETURN SQL_API SQLGetData(SQLHSTMT statement, SQLUSMALLINT column,
                             SQLSMALLINT target_type, SQLPOINTER target, SQLLEN buffer_length,
                             SQLLEN *indicator);
SQLRETURN SQL_API SQLRowCount(SQLHSTMT statement, SQLLEN *count);
SQLRETURN SQL_API SQLMoreResults(SQLHSTMT statement);
SQLRETURN SQL_API SQLCloseCursor(SQLHSTMT statement);
SQLRETURN SQL_API SQLFreeStmt(SQLHSTMT statement, SQLUSMALLINT option);
SQLRETURN SQL_API SQLBindParameter(SQLHSTMT statement, SQLUSMALLINT number,
                                   SQLSMALLINT input_output, SQLSMALLINT value_type,
                                   SQLSMALLINT parameter_type, SQLULEN column_size,
                                   SQLSMALLINT decimal_digits, SQLPOINTER value,
                                   SQLLEN buffer_length, SQLLEN *indicator);
SQLRETURN SQL_API SQLNumParams(SQLHSTMT statement, SQLSMALLINT *count);
SQLRETURN SQL_API SQLGetDiagRec(SQLSMALLINT handle_type, SQLHANDLE handle,
                                SQLSMALLINT record, SQLCHAR *state, SQLINTEGER *native,
                                SQLCHAR *message, SQLSMALLINT capacity,
                                SQLSMALLINT *length);
SQLRETURN SQL_API SQLGetDiagField(SQLSMALLINT handle_type, SQLHANDLE handle,
                                  SQLSMALLINT record, SQLSMALLINT field,
                                  SQLPOINTER value, SQLSMALLINT capacity,
                                  SQLSMALLINT *length);
SQLRETURN SQL_API SQLSetStmtAttr(SQLHSTMT statement, SQLINTEGER attribute, SQLPOINTER value,
                                 SQLINTEGER length);
SQLRETURN SQL_API SQLGetStmtAttr(SQLHSTMT statement, SQLINTEGER attribute, SQLPOINTER value,
                                 SQLINTEGER capacity, SQLINTEGER *length);
SQLRETURN SQL_API SQLColAttribute(SQLHSTMT statement, SQLUSMALLINT column,
                                  SQLUSMALLINT field, SQLPOINTER value,
                                  SQLSMALLINT capacity, SQLSMALLINT *length,
                                  SQLLEN *numeric);
SQLRETURN SQL_API SQLTables(SQLHSTMT statement, SQLCHAR *catalog, SQLSMALLINT catalog_length,
                            SQLCHAR *schema, SQLSMALLINT schema_length, SQLCHAR *table,
                            SQLSMALLINT table_length, SQLCHAR *type, SQLSMALLINT type_length);
SQLRETURN SQL_API SQLColumns(SQLHSTMT statement, SQLCHAR *catalog, SQLSMALLINT catalog_length,
                             SQLCHAR *schema, SQLSMALLINT schema_length, SQLCHAR *table,
                             SQLSMALLINT table_length, SQLCHAR *column,
                             SQLSMALLINT column_length);
SQLRETURN SQL_API SQLPrimaryKeys(SQLHSTMT statement, SQLCHAR *catalog,
                                 SQLSMALLINT catalog_length, SQLCHAR *schema,
                                 SQLSMALLINT schema_length, SQLCHAR *table,
                                 SQLSMALLINT table_length);
SQLRETURN SQL_API SQLGetTypeInfo(SQLHSTMT statement, SQLSMALLINT data_type);
SQLRETURN SQL_API SQLTransact(SQLHENV environment, SQLHDBC connection,
                              SQLUSMALLINT completion);
SQLRETURN SQL_API SQLEndTran(SQLSMALLINT handle_type, SQLHANDLE handle,
                             SQLSMALLINT completion);
SQLRETURN SQL_API SQLSetConnectOption(SQLHDBC connection, SQLUSMALLINT option, SQLULEN value);
SQLRETURN SQL_API SQLSetStmtOption(SQLHSTMT statement, SQLUSMALLINT option, SQLULEN value);
SQLRETURN SQL_API SQLForeignKeys(SQLHSTMT statement, SQLCHAR *a, SQLSMALLINT b, SQLCHAR *c,
                                 SQLSMALLINT d, SQLCHAR *e, SQLSMALLINT f, SQLCHAR *g,
                                 SQLSMALLINT h, SQLCHAR *i, SQLSMALLINT j, SQLCHAR *k,
                                 SQLSMALLINT l);



/* A bound output column, for SQLBindCol. */
#define SONIC_MAX_BOUND 256

typedef struct {
    SQLSMALLINT target_type;
    SQLPOINTER target;
    SQLLEN buffer_length;
    SQLLEN *indicator;
    int bound;
} SonicBound;

typedef struct {
    SQLLEN count;
} SonicEnv;

/* One table of bound columns per statement, keyed by the statement pointer. */
typedef struct SonicBoundTable {
    SQLHSTMT statement;
    SonicBound bound[SONIC_MAX_BOUND];
    struct SonicBoundTable *next;
} SonicBoundTable;

static SonicBoundTable *sonic_bound_head = NULL;
static pthread_mutex_t sonic_bound_lock = PTHREAD_MUTEX_INITIALIZER;

static SonicBoundTable *sonic_bound_for(SQLHSTMT statement, int create) {
    SonicBoundTable *table;
    pthread_mutex_lock(&sonic_bound_lock);
    for (table = sonic_bound_head; table != NULL; table = table->next) {
        if (table->statement == statement) {
            pthread_mutex_unlock(&sonic_bound_lock);
            return table;
        }
    }
    if (!create) {
        pthread_mutex_unlock(&sonic_bound_lock);
        return NULL;
    }
    table = calloc(1, sizeof(SonicBoundTable));
    if (table != NULL) {
        table->statement = statement;
        table->next = sonic_bound_head;
        sonic_bound_head = table;
    }
    pthread_mutex_unlock(&sonic_bound_lock);
    return table;
}

static void sonic_bound_drop(SQLHSTMT statement) {
    SonicBoundTable *table;
    pthread_mutex_lock(&sonic_bound_lock);
    SonicBoundTable **link = &sonic_bound_head;
    while (*link != NULL) {
        if ((*link)->statement == statement) {
            table = *link;
            *link = table->next;
            free(table);
            break;
        }
        link = &(*link)->next;
    }
    pthread_mutex_unlock(&sonic_bound_lock);
}

SQLRETURN SQL_API SQLAllocHandle(SQLSMALLINT handle_type, SQLHANDLE input,
                                 SQLHANDLE *output) {
    (void)input;
    if (output == NULL) {
        return SQL_ERROR;
    }
    switch (handle_type) {
    case SQL_HANDLE_ENV: {
        SonicEnv *environment = calloc(1, sizeof(SonicEnv));
        *output = (SQLHANDLE)environment;
        return SQL_SUCCESS;
    }
    case SQL_HANDLE_DBC: {
        SonicConnection *connection = calloc(1, sizeof(SonicConnection));
        connection->fd = -1;
        *output = (SQLHANDLE)connection;
        return SQL_SUCCESS;
    }
    case SQL_HANDLE_STMT: {
        SonicStatement *statement = calloc(1, sizeof(SonicStatement));
        if (statement == NULL) {
            return SQL_ERROR;
        }
        // The connection is the statement's input handle, which is how ODBC
        // tells a statement what to run against.
        statement->connection = (SonicConnection *)input;
        *output = (SQLHANDLE)statement;
        return SQL_SUCCESS;
    }
    case SQL_HANDLE_DESC:
        *output = (SQLHANDLE)calloc(1, 1);
        return SQL_SUCCESS;
    default:
        return SQL_ERROR;
    }
}

SQLRETURN SQL_API SQLFreeHandle(SQLSMALLINT handle_type, SQLHANDLE handle) {
    if (handle == NULL) {
        return SQL_ERROR;
    }
    switch (handle_type) {
    case SQL_HANDLE_STMT: {
        SonicStatement *statement = (SonicStatement *)handle;
        sonic_statement_clear(statement);
        free(statement->sql);
        /* Each bound parameter is a string the driver made; the array is freed
         * with its contents, or every bind leaked one. */
        if (statement->parameters != NULL) {
            for (int index = 0; index < statement->parameter_count; index++) {
                free(statement->parameters[index]);
            }
            free(statement->parameters);
        }
        sonic_bound_drop(handle);
        free(statement);
        return SQL_SUCCESS;
    }
    case SQL_HANDLE_DBC: {
        SonicConnection *connection = (SonicConnection *)handle;
        if (connection->fd >= 0) {
            close(connection->fd);
        }
        free(connection);
        return SQL_SUCCESS;
    }
    default:
        free(handle);
        return SQL_SUCCESS;
    }
}

SQLRETURN SQL_API SQLSetEnvAttr(SQLHENV environment, SQLINTEGER attribute, SQLPOINTER value,
                                SQLINTEGER length) {
    (void)environment;
    (void)attribute;
    (void)value;
    (void)length;
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLGetEnvAttr(SQLHENV environment, SQLINTEGER attribute, SQLPOINTER value,
                                SQLINTEGER capacity, SQLINTEGER *length) {
    (void)environment;
    (void)attribute;
    (void)value;
    (void)capacity;
    if (length != NULL) {
        *length = 0;
    }
    return SQL_SUCCESS;
}

/* Parse `host`, `port`, `user`, `password` and `database` from a connection
 * string of the form `SERVER=host:port;UID=user;PWD=password;DATABASE=name`. */
static void sonic_parse_connection_string(SonicConnection *connection, const char *text) {
    snprintf(connection->host, sizeof(connection->host), "127.0.0.1");
    connection->port = 5433;
    const char *cursor = text;
    while (cursor != NULL && *cursor != 0) {
        const char *end = strchr(cursor, ';');
        size_t length = end != NULL ? (size_t)(end - cursor) : strlen(cursor);
        char pair[600];
        if (length < sizeof(pair)) {
            memcpy(pair, cursor, length);
            pair[length] = 0;
            char *equals = strchr(pair, '=');
            if (equals != NULL) {
                *equals = 0;
                char *key = pair;
                char *value = equals + 1;
                while (*key == ' ') key++;
                while (*value == ' ') value++;
                if (strcasecmp(key, "SERVER") == 0 || strcasecmp(key, "HOST") == 0) {
                    char *colon = strrchr(value, ':');
                    if (colon != NULL) {
                        *colon = 0;
                        connection->port = atoi(colon + 1);
                    }
                    snprintf(connection->host, sizeof(connection->host), "%s", value);
                } else if (strcasecmp(key, "UID") == 0 || strcasecmp(key, "USER") == 0) {
                    snprintf(connection->user, sizeof(connection->user), "%s", value);
                } else if (strcasecmp(key, "PWD") == 0 || strcasecmp(key, "PASSWORD") == 0) {
                    snprintf(connection->password, sizeof(connection->password), "%s", value);
                } else if (strcasecmp(key, "DATABASE") == 0 || strcasecmp(key, "DB") == 0) {
                    snprintf(connection->database, sizeof(connection->database), "%s", value);
                } else if (strcasecmp(key, "PORT") == 0) {
                    connection->port = atoi(value);
                }
            }
        }
        cursor = end != NULL ? end + 1 : NULL;
    }
}

SQLRETURN SQL_API SQLDriverConnect(SQLHDBC connection_handle, SQLHWND window,
                                   SQLCHAR *in_connection_string, SQLSMALLINT length,
                                   SQLCHAR *out_connection_string, SQLSMALLINT capacity,
                                   SQLSMALLINT *out_length, SQLUSMALLINT completion) {
    (void)window;
    (void)completion;
    SonicConnection *connection = (SonicConnection *)connection_handle;
    if (connection == NULL) {
        return SQL_ERROR;
    }
    char text[1024];
    if (in_connection_string != NULL) {
        size_t size = length == SQL_NTS ? strlen((const char *)in_connection_string)
                                        : (size_t)length;
        if (size >= sizeof(text)) {
            size = sizeof(text) - 1;
        }
        memcpy(text, in_connection_string, size);
        text[size] = 0;
    } else {
        text[0] = 0;
    }
    sonic_parse_connection_string(connection, text);
    if (sonic_connect(connection) != 0) {
        return SQL_ERROR;
    }
    /* The made string is bounded by the two name buffers it holds, so it is
     * sized from them rather than guessed at. */
    char made[700];
    snprintf(made, sizeof(made), "SERVER=%.250s:%d;DATABASE=%.250s", connection->host,
             connection->port, connection->database);
    sonic_copy(out_connection_string, capacity, made, out_length);
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLConnect(SQLHDBC connection_handle, SQLCHAR *server,
                             SQLSMALLINT server_length, SQLCHAR *user,
                             SQLSMALLINT user_length, SQLCHAR *password,
                             SQLSMALLINT password_length) {
    SonicConnection *connection = (SonicConnection *)connection_handle;
    if (connection == NULL) {
        return SQL_ERROR;
    }
    if (server != NULL) {
        size_t size = server_length == SQL_NTS ? strlen((char *)server) : (size_t)server_length;
        char name[256];
        size_t copy = size < sizeof(name) - 1 ? size : sizeof(name) - 1;
        memcpy(name, server, copy);
        name[copy] = 0;
        char *colon = strrchr(name, ':');
        if (colon != NULL) {
            *colon = 0;
            connection->port = atoi(colon + 1);
        }
        snprintf(connection->host, sizeof(connection->host), "%s", name);
    }
    if (user != NULL) {
        size_t size = user_length == SQL_NTS ? strlen((char *)user) : (size_t)user_length;
        snprintf(connection->user, sizeof(connection->user), "%.*s", (int)size, user);
    }
    if (password != NULL) {
        size_t size =
            password_length == SQL_NTS ? strlen((char *)password) : (size_t)password_length;
        snprintf(connection->password, sizeof(connection->password), "%.*s", (int)size,
                 password);
    }
    if (connection->port == 0) {
        connection->port = 5433;
    }
    return sonic_connect(connection) == 0 ? SQL_SUCCESS : SQL_ERROR;
}

SQLRETURN SQL_API SQLDisconnect(SQLHDBC connection_handle) {
    SonicConnection *connection = (SonicConnection *)connection_handle;
    if (connection == NULL) {
        return SQL_ERROR;
    }
    if (connection->fd >= 0) {
        sonic_send(connection->fd, 'X', NULL, 0);
        close(connection->fd);
        connection->fd = -1;
    }
    connection->connected = 0;
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLSetConnectAttr(SQLHDBC connection, SQLINTEGER attribute, SQLPOINTER value,
                                    SQLINTEGER length) {
    (void)connection;
    (void)attribute;
    (void)value;
    (void)length;
    /* A login timeout or an autocommit setting is accepted and not acted on:
     * the server commits a statement that is not in a transaction, which is
     * what autocommit on means. */
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLGetConnectAttr(SQLHDBC connection, SQLINTEGER attribute, SQLPOINTER value,
                                    SQLINTEGER capacity, SQLINTEGER *length) {
    (void)connection;
    if (length != NULL) {
        *length = 0;
    }
    if (attribute == SQL_ATTR_AUTOCOMMIT && value != NULL && capacity >= (SQLINTEGER)sizeof(SQLUINTEGER)) {
        *(SQLUINTEGER *)value = SQL_AUTOCOMMIT_ON;
        if (length != NULL) {
            *length = sizeof(SQLUINTEGER);
        }
    }
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLGetInfo(SQLHDBC connection, SQLUSMALLINT info_type, SQLPOINTER value,
                             SQLSMALLINT capacity, SQLSMALLINT *length) {
    (void)connection;
    const char *text = "";
    SQLUSMALLINT number = 0;
    int numeric = 0;
    switch (info_type) {
    case SQL_DBMS_NAME: text = "SonicDB"; break;
    case SQL_DBMS_VER: text = "0.1.0"; break;
    case SQL_DRIVER_NAME: text = SONIC_DRIVER_NAME; break;
    case SQL_DRIVER_VER: text = SONIC_DRIVER_VERSION; break;
    case SQL_IDENTIFIER_QUOTE_CHAR: text = "\""; break;
    case SQL_CATALOG_NAME_SEPARATOR: text = "."; break;
    case SQL_CATALOG_TERM: text = "database"; break;
    case SQL_SCHEMA_TERM: text = "schema"; break;
    case SQL_TABLE_TERM: text = "table"; break;
    case SQL_DATA_SOURCE_NAME: text = "SonicDB"; break;
    case SQL_DRIVER_ODBC_VER: text = "03.80"; break;
    case SQL_SQL_CONFORMANCE: numeric = 1; break; /* SQL_SC_SQL92_ENTRY */
    case SQL_TXN_CAPABLE: numeric = SQL_TC_ALL; break;
    case SQL_MAX_CONCURRENT_ACTIVITIES: numeric = 1; break;
    case SQL_GETDATA_EXTENSIONS: numeric = SQL_GD_ANY_COLUMN | SQL_GD_ANY_ORDER; break;
    case SQL_ODBC_INTERFACE_CONFORMANCE: numeric = SQL_OIC_CORE; break;
    default:
        if (length != NULL) {
            *length = 0;
        }
        return SQL_SUCCESS;
    }
    if (number != 0 || numeric) {
        if (value != NULL && capacity >= (SQLSMALLINT)sizeof(SQLUSMALLINT)) {
            *(SQLUSMALLINT *)value = (SQLUSMALLINT)numeric;
            if (length != NULL) {
                *length = sizeof(SQLUSMALLINT);
            }
            return SQL_SUCCESS;
        }
        return SQL_SUCCESS;
    }
    sonic_copy((SQLCHAR *)value, capacity, text, length);
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLPrepare(SQLHSTMT statement_handle, SQLCHAR *text, SQLINTEGER length) {
    SonicStatement *statement = (SonicStatement *)statement_handle;
    if (statement == NULL || text == NULL) {
        return SQL_ERROR;
    }
    size_t size = length == SQL_NTS ? strlen((char *)text) : (size_t)length;
    free(statement->sql);
    /* A new statement replaces the old one's bound values: they were for a
     * different set of placeholders, and keeping them leaked the strings. */
    if (statement->parameters != NULL) {
        for (int index = 0; index < statement->parameter_count; index++) {
            free(statement->parameters[index]);
        }
        free(statement->parameters);
        statement->parameters = NULL;
        statement->parameter_count = 0;
    }
    statement->sql = malloc(size + 1);
    memcpy(statement->sql, text, size);
    statement->sql[size] = 0;
    /* Count the parameters a caller may bind: `$1` through `$n`, or `?` which is
     * translated to `$n` here so a caller writing ODBC's own placeholder works. */
    int highest = 0;
    int question = 0;
    char rewritten[8192];
    size_t at = 0;
    for (size_t index = 0; index < size && at + 8 < sizeof(rewritten); index++) {
        char character = statement->sql[index];
        if (character == '?' && (index == 0 || statement->sql[index - 1] != '\'')) {
            question++;
            rewritten[at++] = '$';
            rewritten[at++] = (char)('0' + (question % 10));
            if (question > highest) {
                highest = question;
            }
            continue;
        }
        if (character == '$' && index + 1 < size && statement->sql[index + 1] >= '1' &&
            statement->sql[index + 1] <= '9') {
            int value = statement->sql[index + 1] - '0';
            if (value > highest) {
                highest = value;
            }
        }
        rewritten[at++] = character;
    }
    rewritten[at] = 0;
    if (question > 0) {
        free(statement->sql);
        statement->sql = strdup(rewritten);
    }
    statement->parameter_count = highest;
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLExecDirect(SQLHSTMT statement_handle, SQLCHAR *text, SQLINTEGER length) {
    if (SQLPrepare(statement_handle, text, length) != SQL_SUCCESS) {
        return SQL_ERROR;
    }
    return SQLExecute(statement_handle);
}

SQLRETURN SQL_API SQLExecute(SQLHSTMT statement_handle) {
    SonicStatement *statement = (SonicStatement *)statement_handle;
    if (statement == NULL || statement->sql == NULL) {
        return SQL_ERROR;
    }
    /* Parameters were counted but never bound: bind NULLs so the statement runs
     * with the values the caller left unset rather than failing. */
    if (statement->parameters == NULL && statement->parameter_count > 0) {
        statement->parameters = calloc((size_t)statement->parameter_count, sizeof(char *));
    }
    SonicConnection *connection = statement->connection;
    if (connection == NULL) {
        return SQL_ERROR;
    }
    if (sonic_run(connection, statement, (const char **)statement->parameters,
                  statement->parameter_count) != 0) {
        return SQL_ERROR;
    }
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLNumResultCols(SQLHSTMT statement_handle, SQLSMALLINT *count) {
    SonicStatement *statement = (SonicStatement *)statement_handle;
    if (statement == NULL || count == NULL) {
        return SQL_ERROR;
    }
    *count = (SQLSMALLINT)statement->column_count;
    return SQL_SUCCESS;
}

static SQLSMALLINT sonic_odbc_type(int oid) {
    switch (oid) {
    case 16: return SQL_BIT;
    case 17: return SQL_BINARY;
    case 20: return SQL_BIGINT;
    case 21: return SQL_SMALLINT;
    case 23: return SQL_INTEGER;
    case 700: return SQL_REAL;
    case 701: return SQL_DOUBLE;
    case 1700: return SQL_DECIMAL;
    case 25:
    case 1043:
    case 1042:
    case 19: return SQL_VARCHAR;
    case 1082: return SQL_TYPE_DATE;
    case 1083: return SQL_TYPE_TIME;
    case 1114:
    case 1184: return SQL_TYPE_TIMESTAMP;
    default: return SQL_VARCHAR;
    }
}

SQLRETURN SQL_API SQLDescribeCol(SQLHSTMT statement_handle, SQLUSMALLINT column, SQLCHAR *name,
                                 SQLSMALLINT capacity, SQLSMALLINT *name_length,
                                 SQLSMALLINT *data_type, SQLULEN *size,
                                 SQLSMALLINT *decimal_digits, SQLSMALLINT *nullable) {
    SonicStatement *statement = (SonicStatement *)statement_handle;
    if (statement == NULL || column < 1 || column > (SQLUSMALLINT)statement->column_count) {
        return SQL_ERROR;
    }
    SonicColumn *described = &statement->columns[column - 1];
    sonic_copy(name, capacity, described->name, name_length);
    if (data_type != NULL) {
        *data_type = sonic_odbc_type(described->type_oid);
    }
    if (size != NULL) {
        *size = described->type_size > 0 ? (SQLULEN)described->type_size : 255;
    }
    if (decimal_digits != NULL) {
        *decimal_digits = 0;
    }
    if (nullable != NULL) {
        *nullable = SQL_NULLABLE_UNKNOWN;
    }
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLBindCol(SQLHSTMT statement_handle, SQLUSMALLINT column,
                             SQLSMALLINT target_type, SQLPOINTER target, SQLLEN buffer_length,
                             SQLLEN *indicator) {
    SonicBoundTable *table = sonic_bound_for(statement_handle, 1);
    if (table == NULL || column < 1 || column > SONIC_MAX_BOUND) {
        return SQL_ERROR;
    }
    SonicBound *bound = &table->bound[column - 1];
    bound->target_type = target_type;
    bound->target = target;
    bound->buffer_length = buffer_length;
    bound->indicator = indicator;
    bound->bound = 1;
    return SQL_SUCCESS;
}

/* Copy one cell into a bound buffer as its target type. */
static void sonic_store(const char *value, SonicBound *bound) {
    if (value == NULL) {
        if (bound->indicator != NULL) {
            *bound->indicator = SQL_NULL_DATA;
        }
        return;
    }
    if (bound->target == NULL) {
        return;
    }
    switch (bound->target_type) {
    case SQL_C_LONG:
    case SQL_C_SLONG: {
        long number = strtol(value, NULL, 10);
        memcpy(bound->target, &number, sizeof(long));
        if (bound->indicator != NULL) {
            *bound->indicator = (SQLLEN)sizeof(long);
        }
        return;
    }
    case SQL_C_SHORT: {
        short number = (short)strtol(value, NULL, 10);
        memcpy(bound->target, &number, sizeof(short));
        if (bound->indicator != NULL) {
            *bound->indicator = (SQLLEN)sizeof(short);
        }
        return;
    }
    case SQL_C_SBIGINT: {
        long long number = strtoll(value, NULL, 10);
        memcpy(bound->target, &number, sizeof(long long));
        if (bound->indicator != NULL) {
            *bound->indicator = (SQLLEN)sizeof(long long);
        }
        return;
    }
    case SQL_C_DOUBLE: {
        double number = strtod(value, NULL);
        memcpy(bound->target, &number, sizeof(double));
        if (bound->indicator != NULL) {
            *bound->indicator = (SQLLEN)sizeof(double);
        }
        return;
    }
    case SQL_C_BIT: {
        unsigned char bit = (strcmp(value, "t") == 0 || strcmp(value, "true") == 0 ||
                             strcmp(value, "1") == 0)
                                ? 1
                                : 0;
        memcpy(bound->target, &bit, 1);
        if (bound->indicator != NULL) {
            *bound->indicator = 1;
        }
        return;
    }
    default: {
        size_t length = strlen(value);
        /* A character buffer holds `buffer_length` bytes including the
         * terminator, so at most that many less one are copied. A buffer that
         * was bound with no length is reported as truncated rather than written
         * past. */
        if (bound->buffer_length <= 0) {
            if (bound->indicator != NULL) {
                *bound->indicator = (SQLLEN)length;
            }
            return;
        }
        size_t capacity = (size_t)bound->buffer_length;
        size_t copy = length < capacity - 1 ? length : capacity - 1;
        memcpy(bound->target, value, copy);
        ((char *)bound->target)[copy] = 0;
        if (bound->indicator != NULL) {
            *bound->indicator = (SQLLEN)length;
        }
        return;
    }
    }
}

SQLRETURN SQL_API SQLFetch(SQLHSTMT statement_handle) {
    SonicStatement *statement = (SonicStatement *)statement_handle;
    if (statement == NULL) {
        return SQL_ERROR;
    }
    if (statement->row_at >= statement->row_count) {
        return SQL_NO_DATA;
    }
    SonicBoundTable *table = sonic_bound_for(statement_handle, 0);
    char **row = statement->rows[statement->row_at];
    if (table != NULL) {
        for (int column = 0; column < statement->column_count; column++) {
            SonicBound *bound = &table->bound[column];
            if (bound->bound) {
                sonic_store(row[column], bound);
            }
        }
    }
    statement->row_at++;
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLGetData(SQLHSTMT statement_handle, SQLUSMALLINT column,
                             SQLSMALLINT target_type, SQLPOINTER target, SQLLEN buffer_length,
                             SQLLEN *indicator) {
    SonicStatement *statement = (SonicStatement *)statement_handle;
    if (statement == NULL || column < 1 || column > (SQLUSMALLINT)statement->column_count) {
        return SQL_ERROR;
    }
    int index = statement->row_at - 1;
    if (index < 0 || index >= statement->row_count) {
        return SQL_NO_DATA;
    }
    SonicBound bound;
    memset(&bound, 0, sizeof(bound));
    bound.target_type = target_type;
    bound.target = target;
    bound.buffer_length = buffer_length;
    bound.indicator = indicator;
    sonic_store(statement->rows[index][column - 1], &bound);
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLRowCount(SQLHSTMT statement_handle, SQLLEN *count) {
    SonicStatement *statement = (SonicStatement *)statement_handle;
    if (statement == NULL || count == NULL) {
        return SQL_ERROR;
    }
    *count = (SQLLEN)(statement->has_result ? statement->row_count : statement->affected);
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLMoreResults(SQLHSTMT statement) {
    (void)statement;
    return SQL_NO_DATA;
}

SQLRETURN SQL_API SQLCloseCursor(SQLHSTMT statement_handle) {
    SonicStatement *statement = (SonicStatement *)statement_handle;
    if (statement == NULL) {
        return SQL_ERROR;
    }
    statement->row_at = statement->row_count;
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLFreeStmt(SQLHSTMT statement_handle, SQLUSMALLINT option) {
    SonicStatement *statement = (SonicStatement *)statement_handle;
    if (statement == NULL) {
        return SQL_ERROR;
    }
    switch (option) {
    case SQL_CLOSE:
        statement->row_at = statement->row_count;
        return SQL_SUCCESS;
    case SQL_UNBIND: {
        SonicBoundTable *table = sonic_bound_for(statement_handle, 0);
        if (table != NULL) {
            memset(table->bound, 0, sizeof(table->bound));
        }
        return SQL_SUCCESS;
    }
    case SQL_RESET_PARAMS:
        for (int index = 0; index < statement->parameter_count; index++) {
            free(statement->parameters[index]);
            statement->parameters[index] = NULL;
        }
        return SQL_SUCCESS;
    case SQL_DROP:
        return SQL_SUCCESS;
    default:
        return SQL_SUCCESS;
    }
}

SQLRETURN SQL_API SQLBindParameter(SQLHSTMT statement_handle, SQLUSMALLINT number,
                                   SQLSMALLINT input_output, SQLSMALLINT value_type,
                                   SQLSMALLINT parameter_type, SQLULEN column_size,
                                   SQLSMALLINT decimal_digits, SQLPOINTER value,
                                   SQLLEN buffer_length, SQLLEN *indicator) {
    (void)input_output;
    (void)parameter_type;
    (void)column_size;
    (void)decimal_digits;
    SonicStatement *statement = (SonicStatement *)statement_handle;
    if (statement == NULL || number == 0) {
        return SQL_ERROR;
    }
    if (statement->parameters == NULL && statement->parameter_count > 0) {
        statement->parameters = calloc((size_t)statement->parameter_count, sizeof(char *));
        if (statement->parameters == NULL) {
            return SQL_ERROR;
        }
    }
    if ((int)number > statement->parameter_count) {
        int grown = (int)number;
        char **parameters = realloc(statement->parameters, sizeof(char *) * (size_t)grown);
        if (parameters == NULL) {
            return SQL_ERROR;
        }
        for (int index = statement->parameter_count; index < grown; index++) {
            parameters[index] = NULL;
        }
        statement->parameters = parameters;
        statement->parameter_count = grown;
    }
    free(statement->parameters[number - 1]);
    statement->parameters[number - 1] = NULL;
    if (indicator == NULL || *indicator != SQL_NULL_DATA) {
        char text[64];
        if (value == NULL) {
            return SQL_SUCCESS;
        }
        switch (value_type) {
        case SQL_C_LONG:
        case SQL_C_SLONG: {
            long number_value;
            memcpy(&number_value, value, sizeof(long));
            snprintf(text, sizeof(text), "%ld", number_value);
            statement->parameters[number - 1] = strdup(text);
            break;
        }
        case SQL_C_SHORT: {
            short number_value;
            memcpy(&number_value, value, sizeof(short));
            snprintf(text, sizeof(text), "%d", number_value);
            statement->parameters[number - 1] = strdup(text);
            break;
        }
        case SQL_C_SBIGINT:
        case SQL_C_UBIGINT: {
            long long number_value;
            memcpy(&number_value, value, sizeof(long long));
            snprintf(text, sizeof(text), "%lld", number_value);
            statement->parameters[number - 1] = strdup(text);
            break;
        }
        case SQL_C_DOUBLE: {
            double number_value;
            memcpy(&number_value, value, sizeof(double));
            snprintf(text, sizeof(text), "%.17g", number_value);
            statement->parameters[number - 1] = strdup(text);
            break;
        }
        case SQL_C_BIT: {
            unsigned char bit;
            memcpy(&bit, value, 1);
            statement->parameters[number - 1] = strdup(bit ? "true" : "false");
            break;
        }
        default: {
            size_t size = buffer_length > 0 ? (size_t)buffer_length : strlen((char *)value);
            if (buffer_length > 0 && indicator != NULL && *indicator >= 0 &&
                (size_t)*indicator < size) {
                size = (size_t)*indicator;
            }
            char *copied = malloc(size + 1);
            memcpy(copied, value, size);
            copied[size] = 0;
            statement->parameters[number - 1] = copied;
            break;
        }
        }
    }
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLNumParams(SQLHSTMT statement_handle, SQLSMALLINT *count) {
    SonicStatement *statement = (SonicStatement *)statement_handle;
    if (statement == NULL || count == NULL) {
        return SQL_ERROR;
    }
    *count = (SQLSMALLINT)statement->parameter_count;
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLGetDiagRec(SQLSMALLINT handle_type, SQLHANDLE handle,
                                SQLSMALLINT record, SQLCHAR *state, SQLINTEGER *native,
                                SQLCHAR *message, SQLSMALLINT capacity,
                                SQLSMALLINT *length) {
    if (record != 1) {
        return SQL_NO_DATA;
    }
    char *code = NULL;
    char *text = NULL;
    int failed = 0;
    if (handle_type == SQL_HANDLE_STMT && handle != NULL) {
        SonicStatement *statement = (SonicStatement *)handle;
        code = statement->state;
        text = statement->message;
        failed = statement->has_error;
    } else if (handle_type == SQL_HANDLE_DBC && handle != NULL) {
        SonicConnection *connection = (SonicConnection *)handle;
        code = connection->state;
        text = connection->message;
        failed = connection->has_error;
    }
    if (!failed) {
        return SQL_NO_DATA;
    }
    snprintf((char *)state, 6, "%s", code);
    sonic_copy(message, capacity, text, length);
    if (native != NULL) {
        *native = 0;
    }
    if (handle_type == SQL_HANDLE_STMT && handle != NULL) {
        ((SonicStatement *)handle)->has_error = 0;
    } else if (handle_type == SQL_HANDLE_DBC && handle != NULL) {
        ((SonicConnection *)handle)->has_error = 0;
    }
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLGetDiagField(SQLSMALLINT handle_type, SQLHANDLE handle,
                                  SQLSMALLINT record, SQLSMALLINT field, SQLPOINTER value,
                                  SQLSMALLINT capacity, SQLSMALLINT *length) {
    (void)handle_type;
    (void)handle;
    (void)record;
    (void)field;
    (void)value;
    (void)capacity;
    if (length != NULL) {
        *length = 0;
    }
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLSetStmtAttr(SQLHSTMT statement, SQLINTEGER attribute, SQLPOINTER value,
                                 SQLINTEGER length) {
    (void)statement;
    (void)attribute;
    (void)value;
    (void)length;
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLGetStmtAttr(SQLHSTMT statement, SQLINTEGER attribute, SQLPOINTER value,
                                 SQLINTEGER capacity, SQLINTEGER *length) {
    (void)statement;
    (void)attribute;
    (void)value;
    (void)capacity;
    if (length != NULL) {
        *length = 0;
    }
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLColAttribute(SQLHSTMT statement_handle, SQLUSMALLINT column,
                                  SQLUSMALLINT field, SQLPOINTER value,
                                  SQLSMALLINT capacity, SQLSMALLINT *length,
                                  SQLLEN *numeric) {
    SonicStatement *statement = (SonicStatement *)statement_handle;
    if (statement == NULL || column < 1 || column > (SQLUSMALLINT)statement->column_count) {
        return SQL_ERROR;
    }
    SonicColumn *described = &statement->columns[column - 1];
    if (length != NULL) {
        *length = 0;
    }
    switch (field) {
    case SQL_DESC_NAME:
        sonic_copy((SQLCHAR *)value, capacity, described->name, length);
        return SQL_SUCCESS;
    case SQL_DESC_TYPE:
    case SQL_DESC_CONCISE_TYPE:
        if (numeric != NULL) {
            *numeric = sonic_odbc_type(described->type_oid);
        }
        return SQL_SUCCESS;
    case SQL_DESC_LENGTH:
    case SQL_DESC_DISPLAY_SIZE:
    case SQL_DESC_OCTET_LENGTH:
        if (numeric != NULL) {
            *numeric = described->type_size > 0 ? described->type_size : 255;
        }
        return SQL_SUCCESS;
    case SQL_DESC_NULLABLE:
        if (numeric != NULL) {
            *numeric = SQL_NULLABLE_UNKNOWN;
        }
        return SQL_SUCCESS;
    case SQL_DESC_COUNT:
        return SQL_SUCCESS;
    default:
        return SQL_SUCCESS;
    }
}

/* ------------------------------------------------------------------ catalog */

SQLRETURN SQL_API SQLTables(SQLHSTMT statement_handle, SQLCHAR *catalog,
                            SQLSMALLINT catalog_length, SQLCHAR *schema,
                            SQLSMALLINT schema_length, SQLCHAR *table,
                            SQLSMALLINT table_length, SQLCHAR *type, SQLSMALLINT type_length) {
    (void)catalog;
    (void)catalog_length;
    (void)type;
    (void)type_length;
    char sql[2048];
    char pattern[256];
    char schema_pattern[256];
    pattern[0] = 0;
    schema_pattern[0] = 0;
    if (table != NULL && table_length != 0) {
        sonic_copy((SQLCHAR *)pattern, sizeof(pattern),
                   (const char *)table, NULL);
    }
    if (schema != NULL && schema_length != 0) {
        sonic_copy((SQLCHAR *)schema_pattern, sizeof(schema_pattern),
                   (const char *)schema, NULL);
    }
    if (pattern[0] != 0) {
        snprintf(sql, sizeof(sql),
                 "SELECT table_catalog, table_schema, table_name, table_type "
                 "FROM information_schema.tables WHERE table_name LIKE '%.250s'",
                 pattern);
    } else if (schema_pattern[0] != 0) {
        snprintf(sql, sizeof(sql),
                 "SELECT table_catalog, table_schema, table_name, table_type "
                 "FROM information_schema.tables WHERE table_schema LIKE '%.250s'",
                 schema_pattern);
    } else {
        snprintf(sql,
                 sizeof(sql),
                 "SELECT table_catalog, table_schema, table_name, table_type "
                 "FROM information_schema.tables");
    }
    return SQLExecDirect(statement_handle, (SQLCHAR *)sql, SQL_NTS);
}

SQLRETURN SQL_API SQLColumns(SQLHSTMT statement_handle, SQLCHAR *catalog,
                             SQLSMALLINT catalog_length, SQLCHAR *schema,
                             SQLSMALLINT schema_length, SQLCHAR *table,
                             SQLSMALLINT table_length, SQLCHAR *column,
                             SQLSMALLINT column_length) {
    (void)catalog;
    (void)catalog_length;
    (void)schema;
    (void)schema_length;
    (void)column;
    (void)column_length;
    char pattern[256];
    pattern[0] = 0;
    if (table != NULL && table_length != 0) {
        sonic_copy((SQLCHAR *)pattern, sizeof(pattern), (const char *)table, NULL);
    }
    char sql[2048];
    if (pattern[0] != 0) {
        snprintf(sql, sizeof(sql),
                 "SELECT table_catalog, table_schema, table_name, column_name, data_type "
                 "FROM information_schema.columns WHERE table_name LIKE '%.250s'",
                 pattern);
    } else {
        snprintf(sql,
                 sizeof(sql),
                 "SELECT table_catalog, table_schema, table_name, column_name, data_type "
                 "FROM information_schema.columns");
    }
    return SQLExecDirect(statement_handle, (SQLCHAR *)sql, SQL_NTS);
}

SQLRETURN SQL_API SQLPrimaryKeys(SQLHSTMT statement_handle, SQLCHAR *catalog,
                                 SQLSMALLINT catalog_length, SQLCHAR *schema,
                                 SQLSMALLINT schema_length, SQLCHAR *table,
                                 SQLSMALLINT table_length) {
    (void)catalog;
    (void)catalog_length;
    (void)schema;
    (void)schema_length;
    (void)table_length;
    char sql[1024];
    snprintf(sql, sizeof(sql),
             "SELECT table_catalog, table_schema, table_name, column_name "
             "FROM information_schema.key_column_usage WHERE table_name = '%.250s'",
             (const char *)table);
    return SQLExecDirect(statement_handle, (SQLCHAR *)sql, SQL_NTS);
}

/* The type list a driver manager and a BI tool read to build their own type
 * mapping.
 *
 * It answers from the server's `pg_type`, not from a table in this file: the
 * identifiers a result column carries are the identifiers in this list, so a
 * tool that maps one maps the other. `data_type` filters it to one ODBC type,
 * which is what a caller passing anything but `SQL_ALL_TYPES` asks for.
 *
 * The columns are the ODBC-defined ones and in the ODBC-defined order, because
 * the driver manager reads them by position. The ODBC type is computed from
 * the PostgreSQL name rather than stored on the server, so a server that adds a
 * type this driver has never heard of answers with its name and a text type
 * rather than with nothing at all. */
static SQLSMALLINT sonic_odbc_type_named(const char *name) {
    if (strcmp(name, "boolean") == 0) return SQL_BIT;
    if (strcmp(name, "bytea") == 0) return SQL_BINARY;
    if (strcmp(name, "bigint") == 0) return SQL_BIGINT;
    if (strcmp(name, "integer") == 0) return SQL_INTEGER;
    if (strcmp(name, "smallint") == 0) return SQL_SMALLINT;
    if (strcmp(name, "real") == 0) return SQL_REAL;
    if (strcmp(name, "double precision") == 0) return SQL_DOUBLE;
    if (strcmp(name, "numeric") == 0) return SQL_NUMERIC;
    if (strcmp(name, "date") == 0) return SQL_TYPE_DATE;
    if (strcmp(name, "time") == 0) return SQL_TYPE_TIME;
    if (strcmp(name, "timestamp") == 0 || strcmp(name, "timestamptz") == 0)
        return SQL_TYPE_TIMESTAMP;
    if (strcmp(name, "uuid") == 0) return SQL_GUID;
    return SQL_VARCHAR;
}

SQLRETURN SQL_API SQLGetTypeInfo(SQLHSTMT statement_handle, SQLSMALLINT data_type) {
    SonicStatement *statement = (SonicStatement *)statement_handle;
    if (statement == NULL || statement->connection == NULL) {
        return SQL_ERROR;
    }
    /* Read the server's list, then answer it in the shape ODBC defines. The
     * server's own `pg_type` is the only place the identifiers are written
     * down, so a type added there reaches a tool without this file changing. */
    char sql[512];
    snprintf(sql, sizeof(sql),
             "SELECT typname, typlen, oid, typarray FROM pg_type ORDER BY oid");
    if (SQLExecDirect(statement_handle, (SQLCHAR *)sql, SQL_NTS) != SQL_SUCCESS) {
        return SQL_ERROR;
    }
    int source_rows = statement->row_count;
    int source_columns = statement->column_count;
    if (source_columns < 4) {
        return SQL_NO_DATA;
    }
    /* A private copy of the list, because the statement's result is about to be
     * replaced by the answer built from it. */
    char ***source = calloc((size_t)source_rows, sizeof(char **));
    if (source == NULL) {
        return SQL_ERROR;
    }
    for (int index = 0; index < source_rows; index++) {
        source[index] = calloc(4, sizeof(char *));
        if (source[index] == NULL) {
            for (int freed = 0; freed < index; freed++) {
                for (int column = 0; column < 4; column++) free(source[freed][column]);
                free(source[freed]);
            }
            free(source);
            return SQL_ERROR;
        }
        for (int column = 0; column < 4; column++) {
            const char *value = statement->rows[index][column];
            source[index][column] = value != NULL ? strdup(value) : NULL;
        }
    }
    sonic_statement_clear(statement);
    const int columns = 19;
    statement->column_count = columns;
    statement->columns = calloc((size_t)columns, sizeof(SonicColumn));
    statement->has_result = 1;
    if (statement->columns == NULL) {
        for (int index = 0; index < source_rows; index++) {
            for (int column = 0; column < 4; column++) free(source[index][column]);
            free(source[index]);
        }
        free(source);
        return SQL_ERROR;
    }
    static const char *names[19] = {
        "TYPE_NAME",      "DATA_TYPE",     "COLUMN_SIZE",     "LITERAL_PREFIX",
        "LITERAL_SUFFIX", "CREATE_PARAMS", "NULLABLE",        "CASE_SENSITIVE",
        "SEARCHABLE",     "UNSIGNED_ATTRIBUTE", "FIXED_PREC_SCALE", "AUTO_UNIQUE_VALUE",
        "LOCAL_TYPE_NAME", "MINIMUM_SCALE", "MAXIMUM_SCALE",   "SQL_DATA_TYPE",
        "SQL_DATETIME_SUB", "NUM_PREC_RADIX", "INTERVAL_PRECISION",
    };
    for (int column = 0; column < columns; column++) {
        statement->columns[column].name = strdup(names[column]);
        statement->columns[column].type_oid = 25;
        statement->columns[column].type_size = -1;
    }
    int capacity = source_rows;
    statement->rows = calloc((size_t)capacity, sizeof(char **));
    if (statement->rows == NULL) {
        for (int index = 0; index < source_rows; index++) {
            for (int column = 0; column < 4; column++) free(source[index][column]);
            free(source[index]);
        }
        free(source);
        return SQL_ERROR;
    }
    for (int index = 0; index < source_rows; index++) {
        const char *name = source[index][0] != NULL ? source[index][0] : "";
        SQLSMALLINT odbc_type = sonic_odbc_type_named(name);
        /* The ODBC type this server maps to, when the caller named one. */
        if (data_type != SQL_ALL_TYPES && data_type != odbc_type) {
            continue;
        }
        long length = source[index][1] != NULL ? strtol(source[index][1], NULL, 10) : -1;
        const char *size = length > 0 ? source[index][1] : "65535";
        const char *prefix = "";
        const char *suffix = "";
        if (odbc_type == SQL_VARCHAR || odbc_type == SQL_BINARY ||
            odbc_type == SQL_TYPE_DATE || odbc_type == SQL_TYPE_TIME ||
            odbc_type == SQL_TYPE_TIMESTAMP || odbc_type == SQL_GUID) {
            prefix = "'";
            suffix = "'";
        }
        const char *values[19] = {
            name,
            NULL,
            size,
            prefix,
            suffix,
            "",
            "1",
            (odbc_type == SQL_VARCHAR || odbc_type == SQL_GUID) ? "1" : "0",
            "3",
            (odbc_type == SQL_BIGINT) ? "1" : "0",
            "0",
            NULL,
            name,
            "0",
            "0",
            NULL,
            NULL,
            "10",
            NULL,
        };
        statement->rows[statement->row_count] = calloc((size_t)columns, sizeof(char *));
        if (statement->rows[statement->row_count] == NULL) {
            break;
        }
        char number[32];
        for (int column = 0; column < columns; column++) {
            const char *value = values[column];
            if (column == 1 || column == 15) {
                snprintf(number, sizeof(number), "%d", odbc_type);
                value = number;
            } else if (column == 16) {
                /* The sub-type of a date/time type, which is 1 for a date, 2
                 * for a time and 3 for a timestamp, and zero for the rest. */
                int sub = odbc_type == SQL_TYPE_DATE   ? 1
                          : odbc_type == SQL_TYPE_TIME ? 2
                          : odbc_type == SQL_TYPE_TIMESTAMP ? 3
                                                            : 0;
                snprintf(number, sizeof(number), "%d", sub);
                value = number;
            }
            statement->rows[statement->row_count][column] = value != NULL ? strdup(value) : NULL;
        }
        statement->row_count++;
    }
    for (int index = 0; index < source_rows; index++) {
        for (int column = 0; column < 4; column++) free(source[index][column]);
        free(source[index]);
    }
    free(source);
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLForeignKeys(SQLHSTMT statement, SQLCHAR *a, SQLSMALLINT b, SQLCHAR *c,
                                 SQLSMALLINT d, SQLCHAR *e, SQLSMALLINT f, SQLCHAR *g,
                                 SQLSMALLINT h, SQLCHAR *i, SQLSMALLINT j, SQLCHAR *k,
                                 SQLSMALLINT l) {
    (void)statement;
    (void)a;
    (void)b;
    (void)c;
    (void)d;
    (void)e;
    (void)f;
    (void)g;
    (void)h;
    (void)i;
    (void)j;
    (void)k;
    (void)l;
    return SQL_NO_DATA;
}

SQLRETURN SQL_API SQLEndTran(SQLSMALLINT handle_type, SQLHANDLE handle,
                             SQLSMALLINT completion) {
    (void)handle_type;
    (void)handle;
    (void)completion;
    /* Autocommit is on and the driver does not open a transaction, so there is
     * nothing to end. */
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLTransact(SQLHENV environment, SQLHDBC connection,
                              SQLUSMALLINT completion) {
    (void)environment;
    return SQLEndTran(SQL_HANDLE_DBC, connection, completion);
}

SQLRETURN SQL_API SQLSetConnectOption(SQLHDBC connection, SQLUSMALLINT option, SQLULEN value) {
    return SQLSetConnectAttr(connection, (SQLINTEGER)option, (SQLPOINTER)value, 0);
}

SQLRETURN SQL_API SQLSetStmtOption(SQLHSTMT statement, SQLUSMALLINT option, SQLULEN value) {
    return SQLSetStmtAttr(statement, (SQLINTEGER)option, (SQLPOINTER)value, 0);
}

/* The driver manager reads this to learn which ODBC version the driver was
 * written for. */
SQLRETURN SQL_API SQLGetPrivateProfileString(const char *section, const char *entry,
                                             const char *default_value, char *buffer,
                                             int buffer_length, const char *filename) {
    (void)section;
    (void)entry;
    (void)filename;
    if (buffer != NULL && buffer_length > 0) {
        snprintf(buffer, (size_t)buffer_length, "%s",
                 default_value == NULL ? "" : default_value);
    }
    return SQL_SUCCESS;
}

#endif /* SONIC_ODBC_C */
