/*
 * The C driver's implementation: framing, a JSON reader, and the client.
 *
 * The JSON reader is a small recursive-descent parser over the response body.
 * It is not a general library: it reads one object whose members are the
 * response envelope, and it keeps the raw text of each value so a caller gets
 * the engine's own digits rather than a float that lost them.
 */
/* POSIX: getaddrinfo, strdup and the socket calls are not C11's. */
#define _POSIX_C_SOURCE 200809L
#define _DEFAULT_SOURCE

#include "sonicdb.h"

#include <ctype.h>

/* ------------------------------------------------------------- CRC32C */

/*
 * CRC32C, the Castagnoli polynomial, which is what the frame header carries.
 * A table of 256 entries computed once: the frames are small and the checksum
 * is over a body that is already in memory.
 */
static uint32_t sonic_crc_table[256];
static int sonic_crc_ready = 0;

static void sonic_crc_init(void) {
    if (sonic_crc_ready) {
        return;
    }
    for (uint32_t index = 0; index < 256; index++) {
        uint32_t value = index;
        for (int bit = 0; bit < 8; bit++) {
            value = (value & 1) ? (value >> 1) ^ 0x82f63b78u : value >> 1;
        }
        sonic_crc_table[index] = value;
    }
    sonic_crc_ready = 1;
}

static uint32_t sonic_crc32c(const unsigned char *data, size_t length) {
    sonic_crc_init();
    uint32_t crc = 0xffffffffu;
    for (size_t at = 0; at < length; at++) {
        crc = sonic_crc_table[(crc ^ data[at]) & 0xff] ^ (crc >> 8);
    }
    return crc ^ 0xffffffffu;
}

/* A strdup of our own: it is POSIX rather than C11, and a driver that needs a
 * feature macro to build is a driver that fails to build somewhere. */
static char *sonic_strdup(const char *text) {
    size_t length = strlen(text);
    char *copy = malloc(length + 1);
    if (copy != NULL) {
        memcpy(copy, text, length + 1);
    }
    return copy;
}

/* --------------------------------------------------------------- client */

struct sonic_client {
    int fd;
    char error[512];
    uint64_t next_id;
    size_t max_frame;
};

/* A growable buffer, for the request body. */
typedef struct {
    char *data;
    size_t length;
    size_t capacity;
} sonic_buffer;

static int sonic_buffer_push(sonic_buffer *buffer, const char *data, size_t length) {
    if (buffer->length + length + 1 > buffer->capacity) {
        size_t capacity = buffer->capacity ? buffer->capacity : 256;
        while (capacity < buffer->length + length + 1) {
            capacity *= 2;
        }
        char *grown = realloc(buffer->data, capacity);
        if (grown == NULL) {
            return -1;
        }
        buffer->data = grown;
        buffer->capacity = capacity;
    }
    memcpy(buffer->data + buffer->length, data, length);
    buffer->length += length;
    buffer->data[buffer->length] = 0;
    return 0;
}

/* Push a NUL-terminated string, measuring it rather than trusting a count. */
static int sonic_buffer_text(sonic_buffer *buffer, const char *text) {
    return sonic_buffer_push(buffer, text, strlen(text));
}

static void sonic_buffer_free(sonic_buffer *buffer) {
    free(buffer->data);
    buffer->data = NULL;
    buffer->length = 0;
    buffer->capacity = 0;
}

static void sonic_set_error(sonic_client *client, const char *format, ...) {
    if (client == NULL) {
        return;
    }
    va_list arguments;
    va_start(arguments, format);
    vsnprintf(client->error, sizeof(client->error), format, arguments);
    va_end(arguments);
}

/* Append `text` as a JSON string, escaping what JSON requires. */
static int sonic_escape(sonic_buffer *buffer, const char *text) {
    if (sonic_buffer_push(buffer, "\"", 1) != 0) {
        return -1;
    }
    for (const unsigned char *at = (const unsigned char *)text; *at; at++) {
        switch (*at) {
        case '"': if (sonic_buffer_push(buffer, "\\\"", 2) != 0) return -1; break;
        case '\\': if (sonic_buffer_push(buffer, "\\\\", 2) != 0) return -1; break;
        case '\n': if (sonic_buffer_push(buffer, "\\n", 2) != 0) return -1; break;
        case '\r': if (sonic_buffer_push(buffer, "\\r", 2) != 0) return -1; break;
        case '\t': if (sonic_buffer_push(buffer, "\\t", 2) != 0) return -1; break;
        default:
            if (*at < 0x20) {
                char escape[8];
                int written = snprintf(escape, sizeof(escape), "\\u%04x", *at);
                if (sonic_buffer_push(buffer, escape, (size_t)written) != 0) return -1;
            } else if (sonic_buffer_push(buffer, (const char *)at, 1) != 0) {
                return -1;
            }
        }
    }
    return sonic_buffer_push(buffer, "\"", 1);
}

/* ---------------------------------------------------------------- frame */

static int sonic_write_all(int fd, const char *data, size_t length) {
    size_t at = 0;
    while (at < length) {
        ssize_t written = write(fd, data + at, length - at);
        if (written <= 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        at += (size_t)written;
    }
    return 0;
}

static int sonic_read_all(int fd, char *data, size_t length) {
    size_t at = 0;
    while (at < length) {
        ssize_t read_bytes = read(fd, data + at, length - at);
        if (read_bytes <= 0) {
            if (read_bytes < 0 && errno == EINTR) {
                continue;
            }
            return -1;
        }
        at += (size_t)read_bytes;
    }
    return 0;
}

static int sonic_send_frame(sonic_client *client, const char *body, size_t length) {
    unsigned char header[SONIC_HEADER_BYTES];
    uint32_t crc = sonic_crc32c((const unsigned char *)body, length);
    memcpy(header, SONIC_MAGIC, 4);
    header[4] = (unsigned char)(length >> 24);
    header[5] = (unsigned char)(length >> 16);
    header[6] = (unsigned char)(length >> 8);
    header[7] = (unsigned char)length;
    header[8] = (unsigned char)(crc >> 24);
    header[9] = (unsigned char)(crc >> 16);
    header[10] = (unsigned char)(crc >> 8);
    header[11] = (unsigned char)crc;
    if (sonic_write_all(client->fd, (const char *)header, SONIC_HEADER_BYTES) != 0) {
        sonic_set_error(client, "the frame header could not be sent");
        return -1;
    }
    if (sonic_write_all(client->fd, body, length) != 0) {
        sonic_set_error(client, "the frame body could not be sent");
        return -1;
    }
    return 0;
}

/* Read one frame, answering a malloc'd body the caller frees. */
static char *sonic_read_frame(sonic_client *client, size_t *length_out) {
    unsigned char header[SONIC_HEADER_BYTES];
    if (sonic_read_all(client->fd, (char *)header, SONIC_HEADER_BYTES) != 0) {
        sonic_set_error(client, "the server closed the connection");
        return NULL;
    }
    if (memcmp(header, SONIC_MAGIC, 4) != 0) {
        sonic_set_error(client, "the server did not send a SonicWire frame");
        return NULL;
    }
    size_t length = ((size_t)header[4] << 24) | ((size_t)header[5] << 16) |
                    ((size_t)header[6] << 8) | (size_t)header[7];
    if (length > client->max_frame) {
        sonic_set_error(client, "a frame of %zu bytes is over the %zu limit", length,
                        client->max_frame);
        return NULL;
    }
    uint32_t want = ((uint32_t)header[8] << 24) | ((uint32_t)header[9] << 16) |
                    ((uint32_t)header[10] << 8) | (uint32_t)header[11];
    char *body = malloc(length + 1);
    if (body == NULL) {
        sonic_set_error(client, "no memory for a frame body");
        return NULL;
    }
    if (sonic_read_all(client->fd, body, length) != 0) {
        sonic_set_error(client, "the frame body could not be read");
        free(body);
        return NULL;
    }
    body[length] = 0;
    uint32_t got = sonic_crc32c((const unsigned char *)body, length);
    if (got != want) {
        sonic_set_error(client, "a frame's checksum is %08x and its header says %08x", got,
                        want);
        free(body);
        return NULL;
    }
    *length_out = length;
    return body;
}

/* ----------------------------------------------------------------- JSON */

/*
 * A JSON value, as this driver reads one.
 *
 * The raw text of a scalar is kept so a number's digits are not lost through a
 * double, which is what makes a `u64` above 2^53 survive.
 */
typedef struct sonic_json {
    char *raw;      /* the value's text, for a scalar */
    char *string;   /* the decoded text, for a string */
    int is_null;
    int is_object;
    int is_array;
} sonic_json;

/* Skip whitespace. */
static const char *sonic_skip(const char *at) {
    while (*at && isspace((unsigned char)*at)) {
        at++;
    }
    return at;
}

/* Find the end of a JSON value starting at `at`, which is `{` `[` `"` or a
 * scalar. Answers the position one past it, or NULL when it is malformed. */
static const char *sonic_json_end(const char *at) {
    at = sonic_skip(at);
    if (*at == '"') {
        at++;
        while (*at) {
            if (*at == '\\' && at[1]) {
                at += 2;
                continue;
            }
            if (*at == '"') {
                return at + 1;
            }
            at++;
        }
        return NULL;
    }
    if (*at == '{' || *at == '[') {
        int depth = 0;
        while (*at) {
            if (*at == '"') {
                const char *inner = sonic_json_end(at);
                if (inner == NULL) {
                    return NULL;
                }
                at = inner;
                continue;
            }
            if (*at == '{' || *at == '[') {
                depth++;
            } else if (*at == '}' || *at == ']') {
                depth--;
                if (depth == 0) {
                    return at + 1;
                }
            }
            at++;
        }
        return NULL;
    }
    /* A scalar: a number, true, false or null. */
    const char *start = at;
    while (*at && *at != ',' && *at != '}' && *at != ']' && !isspace((unsigned char)*at)) {
        at++;
    }
    return at == start ? NULL : at;
}

/* Decode a JSON string body (without the quotes) into fresh memory. */
static char *sonic_json_string(const char *start, size_t length) {
    char *out = malloc(length + 1);
    if (out == NULL) {
        return NULL;
    }
    size_t at = 0;
    for (size_t index = 0; index < length; index++) {
        if (start[index] == '\\' && index + 1 < length) {
            index++;
            switch (start[index]) {
            case 'n': out[at++] = '\n'; break;
            case 'r': out[at++] = '\r'; break;
            case 't': out[at++] = '\t'; break;
            case 'b': out[at++] = '\b'; break;
            case 'f': out[at++] = '\f'; break;
            case '"': out[at++] = '"'; break;
            case '\\': out[at++] = '\\'; break;
            case '/': out[at++] = '/'; break;
            case 'u': {
                /* A code point: the messages are ASCII in practice, but a name
                 * can hold one, so it is decoded as UTF-8. */
                if (index + 4 >= length) {
                    free(out);
                    return NULL;
                }
                char hex[5] = {start[index + 1], start[index + 2], start[index + 3],
                               start[index + 4], 0};
                unsigned long point = strtoul(hex, NULL, 16);
                index += 4;
                if (point < 0x80) {
                    out[at++] = (char)point;
                } else if (point < 0x800) {
                    out[at++] = (char)(0xc0 | (point >> 6));
                    out[at++] = (char)(0x80 | (point & 0x3f));
                } else {
                    out[at++] = (char)(0xe0 | (point >> 12));
                    out[at++] = (char)(0x80 | ((point >> 6) & 0x3f));
                    out[at++] = (char)(0x80 | (point & 0x3f));
                }
                break;
            }
            default: out[at++] = start[index];
            }
        } else {
            out[at++] = start[index];
        }
    }
    out[at] = 0;
    return out;
}

/* Read an object's member, answering its value's bounds. `name` must match. */
static int sonic_member(const char *object, const char *name, const char **start,
                        const char **end) {
    const char *at = sonic_skip(object);
    if (*at != '{') {
        return 0;
    }
    at++;
    for (;;) {
        at = sonic_skip(at);
        if (*at == '}') {
            return 0;
        }
        if (*at != '"') {
            return 0;
        }
        const char *key_end = sonic_json_end(at);
        if (key_end == NULL) {
            return 0;
        }
        char *key = sonic_json_string(at + 1, (size_t)(key_end - at - 2));
        if (key == NULL) {
            return 0;
        }
        at = sonic_skip(key_end);
        if (*at != ':') {
            free(key);
            return 0;
        }
        const char *value_start = sonic_skip(at + 1);
        const char *value_end = sonic_json_end(value_start);
        if (value_end == NULL) {
            free(key);
            return 0;
        }
        int matched = strcmp(key, name) == 0;
        free(key);
        if (matched) {
            *start = value_start;
            *end = value_end;
            return 1;
        }
        at = sonic_skip(value_end);
        if (*at == ',') {
            at++;
        }
    }
}

/* Iterate an array's elements. Answers 0 when there are none left. */
static int sonic_array_next(const char **at, const char *array_end, const char **start,
                            const char **end) {
    const char *cursor = sonic_skip(*at);
    if (cursor >= array_end || *cursor == ']') {
        return 0;
    }
    if (*cursor == ',') {
        cursor = sonic_skip(cursor + 1);
    }
    const char *value_end = sonic_json_end(cursor);
    if (value_end == NULL) {
        return 0;
    }
    *start = cursor;
    *end = value_end;
    *at = value_end;
    return 1;
}

/*
 * Read one tagged value: `{"U64": 7}`, `{"Text": "x"}`, `"Null"`.
 *
 * The tag becomes `kind` and the payload's *text* becomes `text`, so a number's
 * digits are kept rather than rounded through a double. A string payload is
 * unescaped; anything else is kept as it stands.
 */
static int sonic_read_value(const char *start, const char *end, sonic_value *out) {
    out->kind = NULL;
    out->text = NULL;
    out->is_null = 0;
    if (*start == '"') {
        char *text = sonic_json_string(start + 1, (size_t)(end - start - 2));
        if (text == NULL) {
            return -1;
        }
        int is_null = strcmp(text, "Null") == 0;
        free(text);
        out->kind = sonic_strdup("Null");
        out->text = sonic_strdup("");
        out->is_null = is_null;
        return (out->kind && out->text) ? 0 : -1;
    }
    if (*start != '{') {
        return -1;
    }
    const char *cursor = start + 1;
    const char *tag_start = NULL;
    const char *tag_end = NULL;
    if (!sonic_array_next(&cursor, end, &tag_start, &tag_end)) {
        return -1;
    }
    /* The tag is a string, then a colon, then the payload. */
    if (*tag_start != '"') {
        return -1;
    }
    out->kind = sonic_json_string(tag_start + 1, (size_t)(tag_end - tag_start - 2));
    if (out->kind == NULL) {
        return -1;
    }
    cursor = sonic_skip(tag_end);
    if (*cursor != ':') {
        return -1;
    }
    const char *payload_start = sonic_skip(cursor + 1);
    const char *payload_end = sonic_json_end(payload_start);
    if (payload_end == NULL) {
        return -1;
    }
    if (*payload_start == '"') {
        out->text = sonic_json_string(payload_start + 1,
                                      (size_t)(payload_end - payload_start - 2));
    } else {
        out->text = malloc((size_t)(payload_end - payload_start) + 1);
        if (out->text != NULL) {
            memcpy(out->text, payload_start, (size_t)(payload_end - payload_start));
            out->text[payload_end - payload_start] = 0;
        }
    }
    return out->text == NULL ? -1 : 0;
}

static void sonic_values_free(sonic_value *values, size_t count) {
    if (values == NULL) {
        return;
    }
    for (size_t index = 0; index < count; index++) {
        free(values[index].kind);
        free(values[index].text);
    }
    free(values);
}

/* Append one row of a result, growing the result's storage. */
static int sonic_append_row(sonic_result *result, const char *start, const char *end) {
    const char *at = start + 1;
    const char *element_start = NULL;
    const char *element_end = NULL;
    size_t width = 0;
    sonic_value *values = NULL;
    size_t capacity = 0;
    while (sonic_array_next(&at, end, &element_start, &element_end)) {
        if (width == capacity) {
            capacity = capacity ? capacity * 2 : 8;
            sonic_value *grown = realloc(values, capacity * sizeof(sonic_value));
            if (grown == NULL) {
                sonic_values_free(values, width);
                return -1;
            }
            values = grown;
        }
        if (sonic_read_value(element_start, element_end, &values[width]) != 0) {
            sonic_values_free(values, width);
            return -1;
        }
        width++;
    }
    sonic_value **grown_rows = realloc(result->rows, (result->row_count + 1) * sizeof(sonic_value *));
    size_t *grown_widths = realloc(result->row_widths, (result->row_count + 1) * sizeof(size_t));
    if (grown_rows == NULL || grown_widths == NULL) {
        free(grown_rows ? grown_rows : result->rows);
        free(grown_widths ? grown_widths : result->row_widths);
        result->rows = NULL;
        result->row_widths = NULL;
        sonic_values_free(values, width);
        return -1;
    }
    result->rows = grown_rows;
    result->row_widths = grown_widths;
    result->rows[result->row_count] = values;
    result->row_widths[result->row_count] = width;
    result->row_count++;
    return 0;
}

/* Parse a response envelope into a result, answering NULL and setting `error`. */
static sonic_result *sonic_parse_result(sonic_client *client, const char *body,
                                        char *kind_out, size_t kind_size,
                                        char *message_out, size_t message_size,
                                        int *is_error) {
    sonic_result *result = calloc(1, sizeof(sonic_result));
    if (result == NULL) {
        sonic_set_error(client, "no memory for a result");
        return NULL;
    }
    kind_out[0] = 0;
    message_out[0] = 0;
    *is_error = 0;

    const char *start = NULL;
    const char *end = NULL;
    if (sonic_member(body, "type", &start, &end)) {
        char *text = sonic_json_string(start + 1, (size_t)(end - start - 2));
        if (text != NULL) {
            snprintf(kind_out, kind_size, "%s", text);
            *is_error = strcmp(text, "error") == 0;
            free(text);
        }
    }
    if (sonic_member(body, "message", &start, &end) && *start == '"') {
        char *text = sonic_json_string(start + 1, (size_t)(end - start - 2));
        if (text != NULL) {
            snprintf(message_out, message_size, "%s", text);
            result->message = text;
        }
    }
    if (sonic_member(body, "affected", &start, &end)) {
        char digits[32];
        size_t length = (size_t)(end - start);
        if (length < sizeof(digits)) {
            memcpy(digits, start, length);
            digits[length] = 0;
            result->affected = strtoull(digits, NULL, 10);
        }
    }
    /* The columns, then the rows. */
    if (sonic_member(body, "columns", &start, &end) && *start == '[') {
        const char *at = start + 1;
        const char *element_start = NULL;
        const char *element_end = NULL;
        while (sonic_array_next(&at, end, &element_start, &element_end)) {
            sonic_column column = {NULL, NULL};
            const char *field_start = NULL;
            const char *field_end = NULL;
            if (sonic_member(element_start, "name", &field_start, &field_end) &&
                *field_start == '"') {
                column.name = sonic_json_string(field_start + 1,
                                                (size_t)(field_end - field_start - 2));
            }
            if (sonic_member(element_start, "data_type", &field_start, &field_end) &&
                *field_start == '"') {
                column.data_type = sonic_json_string(field_start + 1,
                                                     (size_t)(field_end - field_start - 2));
            }
            sonic_column *grown = realloc(result->columns,
                                          (result->column_count + 1) * sizeof(sonic_column));
            if (grown == NULL) {
                free(column.name);
                free(column.data_type);
                sonic_set_error(client, "no memory for a column");
                sonic_result_free(result);
                return NULL;
            }
            result->columns = grown;
            result->columns[result->column_count++] = column;
        }
    }
    if (sonic_member(body, "rows", &start, &end) && *start == '[') {
        /* The iterator reads a value per call, so it starts past the `[`. */
        const char *at = start + 1;
        const char *element_start = NULL;
        const char *element_end = NULL;
        while (sonic_array_next(&at, end, &element_start, &element_end)) {
            if (sonic_append_row(result, element_start, element_end) != 0) {
                sonic_set_error(client, "no memory for a row");
                sonic_result_free(result);
                return NULL;
            }
        }
    }
    return result;
}

/* ---------------------------------------------------------------- client */

const char *sonic_error(const sonic_client *client) {
    return client == NULL ? "" : client->error;
}

static int sonic_connect_address(sonic_client *client, const char *host, int port) {
    char service[16];
    snprintf(service, sizeof(service), "%d", port);
    struct addrinfo hints;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    struct addrinfo *found = NULL;
    int status = getaddrinfo(host, service, &hints, &found);
    if (status != 0) {
        sonic_set_error(client, "cannot resolve %s: %s", host, gai_strerror(status));
        return -1;
    }
    int fd = -1;
    for (struct addrinfo *address = found; address != NULL; address = address->ai_next) {
        fd = socket(address->ai_family, address->ai_socktype, address->ai_protocol);
        if (fd < 0) {
            continue;
        }
        if (connect(fd, address->ai_addr, address->ai_addrlen) == 0) {
            break;
        }
        close(fd);
        fd = -1;
    }
    freeaddrinfo(found);
    if (fd < 0) {
        sonic_set_error(client, "cannot connect to %s:%d", host, port);
        return -1;
    }
    int yes = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));
    client->fd = fd;
    return 0;
}

/* Parse `sonicdb://user:password@host:port/database`. */
static int sonic_parse_dsn(const char *dsn, char *host, size_t host_size, int *port,
                           char *user, size_t user_size, char *password,
                           size_t password_size) {
    const char *at = dsn;
    if (strncmp(at, "sonicdb://", 10) == 0) {
        at += 10;
    }
    /* The user information is before the last `@`. */
    const char *authority = at;
    const char *last_at = NULL;
    for (const char *scan = at; *scan && *scan != '/'; scan++) {
        if (*scan == '@') {
            last_at = scan;
        }
    }
    if (last_at != NULL) {
        const char *colon = memchr(at, ':', (size_t)(last_at - at));
        if (colon != NULL) {
            size_t length = (size_t)(colon - at);
            if (length >= user_size) {
                return -1;
            }
            memcpy(user, at, length);
            user[length] = 0;
            length = (size_t)(last_at - colon - 1);
            if (length >= password_size) {
                return -1;
            }
            memcpy(password, colon + 1, length);
            password[length] = 0;
        } else {
            size_t length = (size_t)(last_at - at);
            if (length >= password_size) {
                return -1;
            }
            memcpy(password, at, length);
            password[length] = 0;
        }
        authority = last_at + 1;
    }
    snprintf(host, host_size, "127.0.0.1");
    *port = SONIC_DEFAULT_PORT;
    const char *colon = strrchr(authority, ':');
    const char *slash = strchr(authority, '/');
    const char *host_end = slash != NULL ? slash : authority + strlen(authority);
    if (colon != NULL && (slash == NULL || colon < slash)) {
        size_t length = (size_t)(colon - authority);
        if (length >= host_size) {
            return -1;
        }
        memcpy(host, authority, length);
        host[length] = 0;
        *port = atoi(colon + 1);
        if (*port <= 0) {
            *port = SONIC_DEFAULT_PORT;
        }
    } else {
        size_t length = (size_t)(host_end - authority);
        if (length >= host_size) {
            return -1;
        }
        memcpy(host, authority, length);
        host[length] = 0;
    }
    return 0;
}

/* Send a request and read the answer into a result. */
static sonic_result *sonic_round_trip(sonic_client *client, sonic_buffer *body,
                                      int *is_error) {
    if (sonic_send_frame(client, body->data, body->length) != 0) {
        return NULL;
    }
    size_t length = 0;
    char *frame = sonic_read_frame(client, &length);
    if (frame == NULL) {
        return NULL;
    }
    char kind[64];
    char message[512];
    sonic_result *result =
        sonic_parse_result(client, frame, kind, sizeof(kind), message, sizeof(message),
                           is_error);
    free(frame);
    if (result == NULL) {
        return NULL;
    }
    if (*is_error) {
        sonic_set_error(client, "%s", message[0] ? message : "the statement failed");
    }
    return result;
}

sonic_client *sonic_open(const char *dsn, int timeout_ms) {
    sonic_client *client = calloc(1, sizeof(sonic_client));
    if (client == NULL) {
        return NULL;
    }
    client->fd = -1;
    client->max_frame = SONIC_DEFAULT_MAX_FRAME;
    client->next_id = 1;

    char host[256], user[256] = "", password[256] = "";
    int port = SONIC_DEFAULT_PORT;
    if (sonic_parse_dsn(dsn, host, sizeof(host), &port, user, sizeof(user), password,
                        sizeof(password)) != 0) {
        sonic_set_error(client, "cannot read the connection string");
        return client;
    }
    if (sonic_connect_address(client, host, port) != 0) {
        return client;
    }
    if (timeout_ms > 0) {
        struct timeval timeout;
        timeout.tv_sec = timeout_ms / 1000;
        timeout.tv_usec = (timeout_ms % 1000) * 1000;
        setsockopt(client->fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
        setsockopt(client->fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
    }
    /* Authenticate. */
    sonic_buffer body = {0};
    if (user[0] != 0) {
        sonic_buffer_text(&body, "{\"type\":\"authenticate_password\",\"user\":");
        sonic_escape(&body, user);
        sonic_buffer_text(&body, ",\"password\":");
        sonic_escape(&body, password);
        sonic_buffer_text(&body, "}");
    } else {
        sonic_buffer_text(&body, "{\"type\":\"authenticate\",\"token\":");
        sonic_escape(&body, password);
        sonic_buffer_text(&body, "}");
    }
    int is_error = 0;
    sonic_result *result = sonic_round_trip(client, &body, &is_error);
    sonic_buffer_free(&body);
    if (result == NULL) {
        return client;
    }
    sonic_result_free(result);
    if (is_error) {
        sonic_set_error(client, "authentication refused");
    }
    return client;
}

void sonic_close(sonic_client *client) {
    if (client == NULL) {
        return;
    }
    if (client->fd >= 0) {
        close(client->fd);
    }
    free(client);
}

sonic_result *sonic_query(sonic_client *client, const char *sql,
                          const char *const *parameters, size_t count) {
    if (client == NULL || client->fd < 0) {
        return NULL;
    }
    sonic_buffer body = {0};
    char head[128];
    int written = snprintf(head, sizeof(head), "{\"type\":\"query\",\"id\":%llu,\"sql\":",
                           (unsigned long long)client->next_id++);
    sonic_buffer_push(&body, head, (size_t)written);
    sonic_escape(&body, sql);
    sonic_buffer_text(&body, ",\"parameters\":[");
    for (size_t index = 0; index < count; index++) {
        if (index > 0) {
            sonic_buffer_text(&body, ",");
        }
        /* A parameter is text, which is what the wire carries for a bound
         * value a caller wrote as a string. */
        sonic_buffer_text(&body, "{\"Text\":");
        sonic_escape(&body, parameters[index]);
        sonic_buffer_text(&body, "}");
    }
    sonic_buffer_text(&body, "]}");
    int is_error = 0;
    sonic_result *result = sonic_round_trip(client, &body, &is_error);
    sonic_buffer_free(&body);
    if (result != NULL && is_error) {
        /* The statement failed. Answering the empty result would read as a
         * statement that returned no rows, which is a different thing. */
        sonic_result_free(result);
        return NULL;
    }
    return result;
}

int64_t sonic_execute(sonic_client *client, const char *sql,
                      const char *const *parameters, size_t count) {
    sonic_result *result = sonic_query(client, sql, parameters, count);
    if (result == NULL) {
        return -1;
    }
    uint64_t affected = result->affected;
    sonic_result_free(result);
    return (int64_t)affected;
}

int sonic_ping(sonic_client *client) {
    if (client == NULL || client->fd < 0) {
        return -1;
    }
    sonic_buffer body = {0};
    sonic_buffer_text(&body, "{\"type\":\"ping\"}");
    int is_error = 0;
    sonic_result *result = sonic_round_trip(client, &body, &is_error);
    sonic_buffer_free(&body);
    if (result == NULL || is_error) {
        sonic_result_free(result);
        return -1;
    }
    sonic_result_free(result);
    return 0;
}

void sonic_result_free(sonic_result *result) {
    if (result == NULL) {
        return;
    }
    for (size_t index = 0; index < result->column_count; index++) {
        free(result->columns[index].name);
        free(result->columns[index].data_type);
    }
    free(result->columns);
    for (size_t row = 0; row < result->row_count; row++) {
        sonic_values_free(result->rows[row], result->row_widths[row]);
    }
    free(result->rows);
    free(result->row_widths);
    free(result->message);
    free(result);
}

size_t sonic_row_count(const sonic_result *result) {
    return result == NULL ? 0 : result->row_count;
}

size_t sonic_column_count(const sonic_result *result) {
    return result == NULL ? 0 : result->column_count;
}

const char *sonic_column_name(const sonic_result *result, size_t column) {
    if (result == NULL || column >= result->column_count || result->columns[column].name == NULL) {
        return "";
    }
    return result->columns[column].name;
}

const char *sonic_column_type(const sonic_result *result, size_t column) {
    if (result == NULL || column >= result->column_count ||
        result->columns[column].data_type == NULL) {
        return "";
    }
    return result->columns[column].data_type;
}

const sonic_value *sonic_value_at(const sonic_result *result, size_t row, size_t column) {
    if (result == NULL || row >= result->row_count) {
        return NULL;
    }
    if (column >= result->row_widths[row]) {
        return NULL;
    }
    return &result->rows[row][column];
}

const char *sonic_value_kind(const sonic_value *value) {
    return value == NULL || value->kind == NULL ? "Null" : value->kind;
}

const char *sonic_value_text(const sonic_value *value) {
    return value == NULL || value->text == NULL ? "" : value->text;
}

int sonic_value_is_null(const sonic_value *value) {
    return value == NULL || value->is_null;
}

uint64_t sonic_affected(const sonic_result *result) {
    return result == NULL ? 0 : result->affected;
}
