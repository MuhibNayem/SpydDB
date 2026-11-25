/*
 * The official C driver for SpydDB: SpydWire v2 (`SPD2`) binary codec with
 * transparent `SPD1` JSON fallback, coalesced frame writes, 64 KiB read
 * buffering, and OpenSSL TLS 1.2+ with CA + hostname verification.
 */
#define _POSIX_C_SOURCE 200809L
#define _DEFAULT_SOURCE

#include "spyddb.h"

#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <inttypes.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#define SPYD_MAX_BINARY_DEPTH 32u
#define SPYD_MAX_DECIMAL_SCALE 38u
#define SPYD_READ_CAP (64u * 1024u)

/* Request opcodes. */
enum {
    SPYD_REQ_AUTH = 0x01,
    SPYD_REQ_AUTH_PASS = 0x02,
    SPYD_REQ_PING = 0x10,
    SPYD_REQ_CANCEL = 0x11,
    SPYD_REQ_QUERY = 0x12,
    SPYD_REQ_PREPARE = 0x13,
    SPYD_REQ_EXEC_PREPARED = 0x14,
    SPYD_REQ_CLOSE_PREPARED = 0x15,
    SPYD_REQ_USE_DB = 0x16,
    SPYD_REQ_BEGIN_TX = 0x17,
    SPYD_REQ_COMMIT_TX = 0x18,
    SPYD_REQ_ROLLBACK_TX = 0x19
};

/* Response opcodes. */
enum {
    SPYD_RESP_AUTHENTICATED = 0x81,
    SPYD_RESP_SCRAM_CHALLENGE = 0x82,
    SPYD_RESP_SCRAM_AUTHENTICATED = 0x83,
    SPYD_RESP_PONG = 0x84,
    SPYD_RESP_CANCELLED = 0x85,
    SPYD_RESP_ERROR = 0x86,
    SPYD_RESP_RESULT = 0x87,
    SPYD_RESP_STMT_PREPARED = 0x88,
    SPYD_RESP_STMT_CLOSED = 0x89,
    SPYD_RESP_DB_SELECTED = 0x8A,
    SPYD_RESP_TX_STATE = 0x8B,
    SPYD_RESP_PREPARED_2PC = 0x90,
    SPYD_RESP_DECIDED_2PC = 0x91,
    SPYD_RESP_APPLIED_2PC = 0x92
};

/* Value tags. */
enum {
    SPYD_VAL_NULL = 0x00,
    SPYD_VAL_BOOL = 0x01,
    SPYD_VAL_U8 = 0x02,
    SPYD_VAL_U16 = 0x03,
    SPYD_VAL_U32 = 0x04,
    SPYD_VAL_U64 = 0x05,
    SPYD_VAL_I8 = 0x06,
    SPYD_VAL_I16 = 0x07,
    SPYD_VAL_I32 = 0x08,
    SPYD_VAL_I64 = 0x09,
    SPYD_VAL_F32 = 0x0A,
    SPYD_VAL_F64 = 0x0B,
    SPYD_VAL_DECIMAL = 0x0C,
    SPYD_VAL_STRING = 0x0D,
    SPYD_VAL_TEXT = 0x0E,
    SPYD_VAL_BYTES = 0x0F,
    SPYD_VAL_TIMESTAMP = 0x10,
    SPYD_VAL_DATE = 0x11,
    SPYD_VAL_UUID = 0x12,
    SPYD_VAL_JSON = 0x13,
    SPYD_VAL_VECTOR = 0x14,
    SPYD_VAL_GEO_POINT = 0x15,
    SPYD_VAL_ENUM = 0x16,
    SPYD_VAL_ARRAY = 0x17,
    SPYD_VAL_JSON_FALLBACK = 0x18
};

/* ------------------------------------------------------------- CRC32C */

static uint32_t spyd_crc_table[256];
static int spyd_crc_ready = 0;

static void spyd_crc_init(void) {
    if (spyd_crc_ready) {
        return;
    }
    for (uint32_t index = 0; index < 256; index++) {
        uint32_t value = index;
        for (int bit = 0; bit < 8; bit++) {
            value = (value & 1u) ? (value >> 1) ^ 0x82f63b78u : (value >> 1);
        }
        spyd_crc_table[index] = value;
    }
    spyd_crc_ready = 1;
}

static uint32_t spyd_crc32c(const unsigned char *data, size_t length) {
    spyd_crc_init();
    uint32_t crc = 0xffffffffu;
    for (size_t at = 0; at < length; at++) {
        crc = spyd_crc_table[(crc ^ data[at]) & 0xffu] ^ (crc >> 8);
    }
    return crc ^ 0xffffffffu;
}

static char *spyd_strdup_len(const char *text, size_t length) {
    char *copy = malloc(length + 1);
    if (copy != NULL) {
        if (length > 0) {
            memcpy(copy, text, length);
        }
        copy[length] = '\0';
    }
    return copy;
}

static char *spyd_strdup(const char *text) {
    return text == NULL ? spyd_strdup_len("", 0) : spyd_strdup_len(text, strlen(text));
}

/* --------------------------------------------------------------- client */

struct spyd_client {
    int fd;
    SSL_CTX *ssl_ctx;
    SSL *ssl;
    int broken;
    char error[512];
    uint64_t next_id;
    size_t max_frame;
    unsigned char *read_buf;
    size_t read_pos;
    size_t read_len;
    size_t read_cap;
    unsigned char *out_buf;
    size_t out_len;
    size_t out_cap;
};

static void spyd_set_error(spyd_client *client, const char *format, ...) {
    if (client == NULL) {
        return;
    }
    va_list arguments;
    va_start(arguments, format);
    vsnprintf(client->error, sizeof(client->error), format, arguments);
    va_end(arguments);
}

static void spyd_clear_error(spyd_client *client) {
    if (client != NULL) {
        client->error[0] = '\0';
    }
}

/* ------------------------------------------------------ out_buf writer */

static int spyd_out_ensure(spyd_client *client, size_t extra) {
    if (extra > SIZE_MAX - client->out_len) {
        return -1;
    }
    size_t needed = client->out_len + extra;
    if (needed <= client->out_cap) {
        return 0;
    }
    size_t cap = client->out_cap ? client->out_cap : 512u;
    while (cap < needed) {
        if (cap > SIZE_MAX / 2u) {
            cap = needed;
            break;
        }
        cap *= 2u;
    }
    unsigned char *grown = realloc(client->out_buf, cap);
    if (grown == NULL) {
        return -1;
    }
    client->out_buf = grown;
    client->out_cap = cap;
    return 0;
}

static int spyd_out_reset(spyd_client *client) {
    client->out_len = 0;
    if (spyd_out_ensure(client, SPYD_HEADER_BYTES) != 0) {
        return -1;
    }
    client->out_len = SPYD_HEADER_BYTES;
    return 0;
}

static int spyd_out_u8(spyd_client *client, uint8_t v) {
    if (spyd_out_ensure(client, 1) != 0) {
        return -1;
    }
    client->out_buf[client->out_len++] = v;
    return 0;
}

static int spyd_out_u32(spyd_client *client, uint32_t v) {
    if (spyd_out_ensure(client, 4) != 0) {
        return -1;
    }
    unsigned char *p = client->out_buf + client->out_len;
    p[0] = (unsigned char)(v >> 24);
    p[1] = (unsigned char)(v >> 16);
    p[2] = (unsigned char)(v >> 8);
    p[3] = (unsigned char)v;
    client->out_len += 4;
    return 0;
}

static int spyd_out_u64(spyd_client *client, uint64_t v) {
    if (spyd_out_ensure(client, 8) != 0) {
        return -1;
    }
    unsigned char *p = client->out_buf + client->out_len;
    p[0] = (unsigned char)(v >> 56);
    p[1] = (unsigned char)(v >> 48);
    p[2] = (unsigned char)(v >> 40);
    p[3] = (unsigned char)(v >> 32);
    p[4] = (unsigned char)(v >> 24);
    p[5] = (unsigned char)(v >> 16);
    p[6] = (unsigned char)(v >> 8);
    p[7] = (unsigned char)v;
    client->out_len += 8;
    return 0;
}

static int spyd_out_str(spyd_client *client, const char *s) {
    size_t len = s != NULL ? strlen(s) : 0u;
    if (len > UINT32_MAX) {
        return -1;
    }
    if (spyd_out_u32(client, (uint32_t)len) != 0) {
        return -1;
    }
    if (len == 0) {
        return 0;
    }
    if (spyd_out_ensure(client, len) != 0) {
        return -1;
    }
    memcpy(client->out_buf + client->out_len, s, len);
    client->out_len += len;
    return 0;
}

/* ----------------------------------------------------------- transport */

static int spyd_write_all(spyd_client *client, const unsigned char *data, size_t length) {
    size_t at = 0;
    while (at < length) {
        size_t chunk = length - at;
        if (chunk > (size_t)INT32_MAX) {
            chunk = (size_t)INT32_MAX;
        }
        if (client->ssl != NULL) {
            int written = SSL_write(client->ssl, data + at, (int)chunk);
            if (written <= 0) {
                int err = SSL_get_error(client->ssl, written);
                if (err == SSL_ERROR_WANT_WRITE) {
                    continue;
                }
                return -1;
            }
            at += (size_t)written;
        } else {
            ssize_t written = send(client->fd, data + at, chunk, 0);
            if (written <= 0) {
                if (written < 0 && errno == EINTR) {
                    continue;
                }
                return -1;
            }
            at += (size_t)written;
        }
    }
    return 0;
}

static int spyd_send_out_frame(spyd_client *client) {
    if (client->out_len < SPYD_HEADER_BYTES) {
        spyd_set_error(client, "invalid frame buffer state");
        return -1;
    }
    size_t body_len = client->out_len - SPYD_HEADER_BYTES;
    if (body_len > UINT32_MAX) {
        spyd_set_error(client, "frame exceeds 4 GiB limit");
        return -1;
    }
    const unsigned char *body = client->out_buf + SPYD_HEADER_BYTES;
    uint32_t crc = spyd_crc32c(body, body_len);
    unsigned char *h = client->out_buf;
    memcpy(h, SPYD_MAGIC_V2, 4);
    h[4] = (unsigned char)(body_len >> 24);
    h[5] = (unsigned char)(body_len >> 16);
    h[6] = (unsigned char)(body_len >> 8);
    h[7] = (unsigned char)body_len;
    h[8] = (unsigned char)(crc >> 24);
    h[9] = (unsigned char)(crc >> 16);
    h[10] = (unsigned char)(crc >> 8);
    h[11] = (unsigned char)crc;
    if (spyd_write_all(client, client->out_buf, client->out_len) != 0) {
        client->broken = 1;
        spyd_set_error(client, "cannot send SpydWire frame");
        return -1;
    }
    return 0;
}

static int spyd_read_exact_buffered(spyd_client *client, unsigned char *dst, size_t need) {
    size_t copied = 0;
    while (copied < need) {
        if (client->read_pos < client->read_len) {
            size_t avail = client->read_len - client->read_pos;
            size_t take = avail < (need - copied) ? avail : (need - copied);
            memcpy(dst + copied, client->read_buf + client->read_pos, take);
            client->read_pos += take;
            copied += take;
            continue;
        }
        client->read_pos = 0;
        client->read_len = 0;
        ssize_t n;
        if (client->ssl != NULL) {
            int r = SSL_read(client->ssl, client->read_buf, (int)client->read_cap);
            if (r <= 0) {
                int err = SSL_get_error(client->ssl, r);
                if (err == SSL_ERROR_WANT_READ) {
                    continue;
                }
                return -1;
            }
            n = r;
        } else {
            n = recv(client->fd, client->read_buf, client->read_cap, 0);
            if (n < 0 && errno == EINTR) {
                continue;
            }
            if (n <= 0) {
                return -1;
            }
        }
        client->read_len = (size_t)n;
    }
    return 0;
}

static unsigned char *spyd_read_frame_versioned(spyd_client *client, size_t *length_out,
                                                int *is_v2_out) {
    unsigned char header[SPYD_HEADER_BYTES];
    if (spyd_read_exact_buffered(client, header, SPYD_HEADER_BYTES) != 0) {
        client->broken = 1;
        spyd_set_error(client, "the server closed the connection");
        return NULL;
    }
    int is_v2 = memcmp(header, SPYD_MAGIC_V2, 4) == 0;
    int is_v1 = !is_v2 && memcmp(header, SPYD_MAGIC, 4) == 0;
    if (!is_v2 && !is_v1) {
        client->broken = 1;
        spyd_set_error(client, "the server did not send a valid SpydWire frame");
        return NULL;
    }
    size_t length = ((size_t)header[4] << 24) | ((size_t)header[5] << 16) |
                    ((size_t)header[6] << 8) | (size_t)header[7];
    if (length > client->max_frame) {
        client->broken = 1;
        spyd_set_error(client, "a frame of %zu bytes exceeds the %zu limit", length,
                       client->max_frame);
        return NULL;
    }
    uint32_t want = ((uint32_t)header[8] << 24) | ((uint32_t)header[9] << 16) |
                    ((uint32_t)header[10] << 8) | (uint32_t)header[11];
    unsigned char *body = malloc(length + 1);
    if (body == NULL) {
        client->broken = 1;
        spyd_set_error(client, "no memory for frame body");
        return NULL;
    }
    if (length > 0 && spyd_read_exact_buffered(client, body, length) != 0) {
        free(body);
        client->broken = 1;
        spyd_set_error(client, "the frame body could not be read");
        return NULL;
    }
    body[length] = '\0';
    uint32_t got = spyd_crc32c(body, length);
    if (got != want) {
        free(body);
        client->broken = 1;
        spyd_set_error(client, "frame checksum mismatch (%08x vs header %08x)", got, want);
        return NULL;
    }
    *length_out = length;
    *is_v2_out = is_v2;
    return body;
}

/* ----------------------------------------------------- text buffer (array/dec) */

typedef struct {
    char *data;
    size_t length;
    size_t capacity;
} spyd_strbuf;

static int spyd_strbuf_push(spyd_strbuf *b, const char *s, size_t n) {
    if (n > SIZE_MAX - b->length - 1u) {
        return -1;
    }
    if (b->length + n + 1u > b->capacity) {
        size_t cap = b->capacity ? b->capacity : 64u;
        while (cap < b->length + n + 1u) {
            cap *= 2u;
        }
        char *grown = realloc(b->data, cap);
        if (grown == NULL) {
            return -1;
        }
        b->data = grown;
        b->capacity = cap;
    }
    if (n > 0) {
        memcpy(b->data + b->length, s, n);
        b->length += n;
    }
    b->data[b->length] = '\0';
    return 0;
}

static char *spyd_format_i128_decimal(const unsigned char raw[16], uint8_t scale) {
    uint32_t limbs[4];
    limbs[0] = ((uint32_t)raw[0] << 24) | ((uint32_t)raw[1] << 16) |
               ((uint32_t)raw[2] << 8) | (uint32_t)raw[3];
    limbs[1] = ((uint32_t)raw[4] << 24) | ((uint32_t)raw[5] << 16) |
               ((uint32_t)raw[6] << 8) | (uint32_t)raw[7];
    limbs[2] = ((uint32_t)raw[8] << 24) | ((uint32_t)raw[9] << 16) |
               ((uint32_t)raw[10] << 8) | (uint32_t)raw[11];
    limbs[3] = ((uint32_t)raw[12] << 24) | ((uint32_t)raw[13] << 16) |
               ((uint32_t)raw[14] << 8) | (uint32_t)raw[15];
    int negative = (raw[0] & 0x80u) != 0;
    if (negative) {
        uint64_t carry = 1u;
        for (int i = 3; i >= 0; i--) {
            uint64_t inv = (uint64_t)(~limbs[i]) + carry;
            limbs[i] = (uint32_t)inv;
            carry = inv >> 32;
        }
    }
    char rev[48];
    size_t len = 0;
    while (limbs[0] || limbs[1] || limbs[2] || limbs[3] || len == 0) {
        uint64_t rem = 0;
        for (int i = 0; i < 4; i++) {
            uint64_t cur = (rem << 32) | limbs[i];
            limbs[i] = (uint32_t)(cur / 10u);
            rem = cur % 10u;
        }
        rev[len++] = (char)('0' + rem);
    }
    while (len <= (size_t)scale) {
        rev[len++] = '0';
    }
    size_t out_len = len + (negative ? 1u : 0u) + (scale > 0 ? 1u : 0u);
    char *out = malloc(out_len + 1u);
    if (out == NULL) {
        return NULL;
    }
    size_t pos = 0;
    if (negative) {
        out[pos++] = '-';
    }
    for (size_t i = len; i > 0; i--) {
        if (scale > 0 && i == (size_t)scale) {
            out[pos++] = '.';
        }
        out[pos++] = rev[i - 1u];
    }
    out[pos] = '\0';
    return out;
}

/* --------------------------------------------------- SPD1 JSON fallback */

static void spyd_values_free(spyd_value *values, size_t count) {
    if (values == NULL) {
        return;
    }
    for (size_t index = 0; index < count; index++) {
        free(values[index].kind);
        free(values[index].text);
    }
    free(values);
}

static void spyd_columns_free(spyd_column *columns, size_t count) {
    if (columns == NULL) {
        return;
    }
    for (size_t i = 0; i < count; i++) {
        free(columns[i].name);
        free(columns[i].data_type);
    }
    free(columns);
}

static const char *spyd_skip(const char *at) {
    while (*at && isspace((unsigned char)*at)) {
        at++;
    }
    return at;
}

static const char *spyd_json_end(const char *at) {
    at = spyd_skip(at);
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
                const char *inner = spyd_json_end(at);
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
    const char *start = at;
    while (*at && *at != ',' && *at != '}' && *at != ']' && !isspace((unsigned char)*at)) {
        at++;
    }
    return at == start ? NULL : at;
}

static char *spyd_json_string(const char *start, size_t length) {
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
    out[at] = '\0';
    return out;
}

static int spyd_member(const char *object, const char *name, const char **start,
                       const char **end) {
    const char *at = spyd_skip(object);
    if (*at != '{') {
        return 0;
    }
    at++;
    for (;;) {
        at = spyd_skip(at);
        if (*at == '}' || *at != '"') {
            return 0;
        }
        const char *key_end = spyd_json_end(at);
        if (key_end == NULL) {
            return 0;
        }
        char *key = spyd_json_string(at + 1, (size_t)(key_end - at - 2));
        if (key == NULL) {
            return 0;
        }
        at = spyd_skip(key_end);
        if (*at != ':') {
            free(key);
            return 0;
        }
        const char *value_start = spyd_skip(at + 1);
        const char *value_end = spyd_json_end(value_start);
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
        at = spyd_skip(value_end);
        if (*at == ',') {
            at++;
        }
    }
}

static int spyd_array_next(const char **at, const char *array_end, const char **start,
                           const char **end) {
    const char *cursor = spyd_skip(*at);
    if (cursor >= array_end || *cursor == ']') {
        return 0;
    }
    if (*cursor == ',') {
        cursor = spyd_skip(cursor + 1);
    }
    const char *value_end = spyd_json_end(cursor);
    if (value_end == NULL) {
        return 0;
    }
    *start = cursor;
    *end = value_end;
    *at = value_end;
    return 1;
}

static int spyd_read_json_value(const char *start, const char *end, spyd_value *out) {
    out->kind = NULL;
    out->text = NULL;
    out->is_null = 0;
    if (*start == '"') {
        char *text = spyd_json_string(start + 1, (size_t)(end - start - 2));
        if (text == NULL) {
            return -1;
        }
        int is_null = strcmp(text, "Null") == 0;
        free(text);
        out->kind = spyd_strdup("Null");
        out->text = spyd_strdup("");
        out->is_null = is_null;
        return (out->kind && out->text) ? 0 : -1;
    }
    if (*start != '{') {
        return -1;
    }
    const char *cursor = start + 1;
    const char *tag_start = NULL;
    const char *tag_end = NULL;
    if (!spyd_array_next(&cursor, end, &tag_start, &tag_end) || *tag_start != '"') {
        return -1;
    }
    out->kind = spyd_json_string(tag_start + 1, (size_t)(tag_end - tag_start - 2));
    if (out->kind == NULL) {
        return -1;
    }
    cursor = spyd_skip(tag_end);
    if (*cursor != ':') {
        return -1;
    }
    const char *payload_start = spyd_skip(cursor + 1);
    const char *payload_end = spyd_json_end(payload_start);
    if (payload_end == NULL) {
        return -1;
    }
    if (*payload_start == '"') {
        out->text = spyd_json_string(payload_start + 1,
                                     (size_t)(payload_end - payload_start - 2));
    } else {
        out->text = spyd_strdup_len(payload_start, (size_t)(payload_end - payload_start));
    }
    return out->text == NULL ? -1 : 0;
}

static spyd_result *spyd_parse_json_result(spyd_client *client, const char *body,
                                           char *kind_out, size_t kind_size,
                                           char *message_out, size_t message_size,
                                           int *is_error) {
    spyd_result *result = calloc(1, sizeof(spyd_result));
    if (result == NULL) {
        spyd_set_error(client, "no memory for result");
        return NULL;
    }
    kind_out[0] = '\0';
    message_out[0] = '\0';
    *is_error = 0;

    const char *start = NULL;
    const char *end = NULL;
    if (spyd_member(body, "type", &start, &end) && *start == '"') {
        char *text = spyd_json_string(start + 1, (size_t)(end - start - 2));
        if (text != NULL) {
            snprintf(kind_out, kind_size, "%s", text);
            *is_error = strcmp(text, "error") == 0;
            free(text);
        }
    }
    if (spyd_member(body, "message", &start, &end) && *start == '"') {
        char *text = spyd_json_string(start + 1, (size_t)(end - start - 2));
        if (text != NULL) {
            snprintf(message_out, message_size, "%s", text);
            result->message = text;
        }
    }
    if (spyd_member(body, "affected", &start, &end)) {
        char digits[32];
        size_t length = (size_t)(end - start);
        if (length < sizeof(digits)) {
            memcpy(digits, start, length);
            digits[length] = '\0';
            result->affected = strtoull(digits, NULL, 10);
        }
    }
    if (spyd_member(body, "columns", &start, &end) && *start == '[') {
        const char *at = start + 1;
        const char *element_start = NULL;
        const char *element_end = NULL;
        while (spyd_array_next(&at, end, &element_start, &element_end)) {
            spyd_column column = {NULL, NULL};
            const char *field_start = NULL;
            const char *field_end = NULL;
            if (spyd_member(element_start, "name", &field_start, &field_end) &&
                *field_start == '"') {
                column.name = spyd_json_string(field_start + 1,
                                               (size_t)(field_end - field_start - 2));
            }
            if (spyd_member(element_start, "data_type", &field_start, &field_end) &&
                *field_start == '"') {
                column.data_type = spyd_json_string(field_start + 1,
                                                    (size_t)(field_end - field_start - 2));
            }
            spyd_column *grown = realloc(result->columns,
                                         (result->column_count + 1) * sizeof(spyd_column));
            if (grown == NULL) {
                free(column.name);
                free(column.data_type);
                spyd_result_free(result);
                return NULL;
            }
            result->columns = grown;
            result->columns[result->column_count++] = column;
        }
    }
    if (spyd_member(body, "rows", &start, &end) && *start == '[') {
        const char *at = start + 1;
        const char *element_start = NULL;
        const char *element_end = NULL;
        while (spyd_array_next(&at, end, &element_start, &element_end)) {
            const char *rat = element_start + 1;
            const char *cell_start = NULL;
            const char *cell_end = NULL;
            size_t width = 0;
            size_t cap = 0;
            spyd_value *values = NULL;
            while (spyd_array_next(&rat, element_end, &cell_start, &cell_end)) {
                if (width == cap) {
                    cap = cap ? cap * 2u : 8u;
                    spyd_value *grown = realloc(values, cap * sizeof(spyd_value));
                    if (grown == NULL) {
                        spyd_values_free(values, width);
                        spyd_result_free(result);
                        return NULL;
                    }
                    values = grown;
                }
                if (spyd_read_json_value(cell_start, cell_end, &values[width]) != 0) {
                    spyd_values_free(values, width);
                    spyd_result_free(result);
                    return NULL;
                }
                width++;
            }
            spyd_value **grown_rows =
                realloc(result->rows, (result->row_count + 1) * sizeof(spyd_value *));
            size_t *grown_widths =
                realloc(result->row_widths, (result->row_count + 1) * sizeof(size_t));
            if (grown_rows == NULL || grown_widths == NULL) {
                free(grown_rows ? grown_rows : result->rows);
                free(grown_widths ? grown_widths : result->row_widths);
                result->rows = NULL;
                result->row_widths = NULL;
                spyd_values_free(values, width);
                spyd_result_free(result);
                return NULL;
            }
            result->rows = grown_rows;
            result->row_widths = grown_widths;
            result->rows[result->row_count] = values;
            result->row_widths[result->row_count] = width;
            result->row_count++;
        }
    }
    return result;
}

/* ----------------------------------------------------- SPD2 binary reader */

typedef struct {
    const unsigned char *buf;
    size_t pos;
    size_t len;
} spyd_bin_reader;

static size_t br_rem(const spyd_bin_reader *r) {
    return r->len >= r->pos ? r->len - r->pos : 0u;
}

static int br_take(spyd_bin_reader *r, size_t n, const unsigned char **out) {
    if (n > br_rem(r)) {
        return -1;
    }
    *out = r->buf + r->pos;
    r->pos += n;
    return 0;
}

static int br_u8(spyd_bin_reader *r, uint8_t *out) {
    const unsigned char *p = NULL;
    if (br_take(r, 1, &p) != 0) {
        return -1;
    }
    *out = p[0];
    return 0;
}

static int br_bool(spyd_bin_reader *r, int *out) {
    uint8_t b = 0;
    if (br_u8(r, &b) != 0 || (b != 0 && b != 1)) {
        return -1;
    }
    *out = (int)b;
    return 0;
}

static int br_u16(spyd_bin_reader *r, uint16_t *out) {
    const unsigned char *p = NULL;
    if (br_take(r, 2, &p) != 0) {
        return -1;
    }
    *out = (uint16_t)(((uint16_t)p[0] << 8) | (uint16_t)p[1]);
    return 0;
}

static int br_u32(spyd_bin_reader *r, uint32_t *out) {
    const unsigned char *p = NULL;
    if (br_take(r, 4, &p) != 0) {
        return -1;
    }
    *out = ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) |
           ((uint32_t)p[2] << 8) | (uint32_t)p[3];
    return 0;
}

static int br_u64(spyd_bin_reader *r, uint64_t *out) {
    const unsigned char *p = NULL;
    if (br_take(r, 8, &p) != 0) {
        return -1;
    }
    *out = ((uint64_t)p[0] << 56) | ((uint64_t)p[1] << 48) |
           ((uint64_t)p[2] << 40) | ((uint64_t)p[3] << 32) |
           ((uint64_t)p[4] << 24) | ((uint64_t)p[5] << 16) |
           ((uint64_t)p[6] << 8) | (uint64_t)p[7];
    return 0;
}

static int br_count(spyd_bin_reader *r, size_t min_bytes, size_t *out) {
    uint32_t c = 0;
    if (br_u32(r, &c) != 0) {
        return -1;
    }
    if (min_bytes > 0 && (size_t)c > br_rem(r) / min_bytes) {
        return -1;
    }
    *out = (size_t)c;
    return 0;
}

static char *br_str(spyd_bin_reader *r) {
    size_t n = 0;
    if (br_count(r, 1u, &n) != 0) {
        return NULL;
    }
    const unsigned char *p = NULL;
    if (br_take(r, n, &p) != 0) {
        return NULL;
    }
    return spyd_strdup_len((const char *)p, n);
}

static spyd_column *br_columns(spyd_bin_reader *r, size_t *count_out) {
    size_t n = 0;
    if (br_count(r, 8u, &n) != 0) {
        return NULL;
    }
    spyd_column *cols = n == 0 ? calloc(1, sizeof(spyd_column))
                               : calloc(n, sizeof(spyd_column));
    if (cols == NULL) {
        return NULL;
    }
    for (size_t i = 0; i < n; i++) {
        cols[i].name = br_str(r);
        cols[i].data_type = br_str(r);
        if (cols[i].name == NULL || cols[i].data_type == NULL) {
            spyd_columns_free(cols, n);
            return NULL;
        }
    }
    *count_out = n;
    return cols;
}

static int br_value(spyd_bin_reader *r, spyd_value *out, unsigned int depth) {
    out->kind = NULL;
    out->text = NULL;
    out->is_null = 0;
    if (depth > SPYD_MAX_BINARY_DEPTH) {
        return -1;
    }
    uint8_t tag = 0;
    if (br_u8(r, &tag) != 0) {
        return -1;
    }
    char num_buf[96];
    switch (tag) {
    case SPYD_VAL_NULL:
        out->kind = spyd_strdup("Null");
        out->text = spyd_strdup("");
        out->is_null = 1;
        break;
    case SPYD_VAL_BOOL: {
        int b = 0;
        if (br_bool(r, &b) != 0) {
            return -1;
        }
        out->kind = spyd_strdup("Bool");
        out->text = spyd_strdup(b ? "true" : "false");
        break;
    }
    case SPYD_VAL_U8: {
        uint8_t v = 0;
        if (br_u8(r, &v) != 0) return -1;
        snprintf(num_buf, sizeof(num_buf), "%u", (unsigned int)v);
        out->kind = spyd_strdup("U8");
        out->text = spyd_strdup(num_buf);
        break;
    }
    case SPYD_VAL_U16: {
        uint16_t v = 0;
        if (br_u16(r, &v) != 0) return -1;
        snprintf(num_buf, sizeof(num_buf), "%u", (unsigned int)v);
        out->kind = spyd_strdup("U16");
        out->text = spyd_strdup(num_buf);
        break;
    }
    case SPYD_VAL_U32: {
        uint32_t v = 0;
        if (br_u32(r, &v) != 0) return -1;
        snprintf(num_buf, sizeof(num_buf), "%" PRIu32, v);
        out->kind = spyd_strdup("U32");
        out->text = spyd_strdup(num_buf);
        break;
    }
    case SPYD_VAL_U64: {
        uint64_t v = 0;
        if (br_u64(r, &v) != 0) return -1;
        snprintf(num_buf, sizeof(num_buf), "%" PRIu64, v);
        out->kind = spyd_strdup("U64");
        out->text = spyd_strdup(num_buf);
        break;
    }
    case SPYD_VAL_I8: {
        uint8_t u = 0;
        if (br_u8(r, &u) != 0) return -1;
        snprintf(num_buf, sizeof(num_buf), "%d", (int)(int8_t)u);
        out->kind = spyd_strdup("I8");
        out->text = spyd_strdup(num_buf);
        break;
    }
    case SPYD_VAL_I16: {
        uint16_t u = 0;
        if (br_u16(r, &u) != 0) return -1;
        snprintf(num_buf, sizeof(num_buf), "%d", (int)(int16_t)u);
        out->kind = spyd_strdup("I16");
        out->text = spyd_strdup(num_buf);
        break;
    }
    case SPYD_VAL_I32: {
        uint32_t u = 0;
        if (br_u32(r, &u) != 0) return -1;
        snprintf(num_buf, sizeof(num_buf), "%" PRId32, (int32_t)u);
        out->kind = spyd_strdup("I32");
        out->text = spyd_strdup(num_buf);
        break;
    }
    case SPYD_VAL_I64: {
        uint64_t u = 0;
        if (br_u64(r, &u) != 0) return -1;
        snprintf(num_buf, sizeof(num_buf), "%" PRId64, (int64_t)u);
        out->kind = spyd_strdup("I64");
        out->text = spyd_strdup(num_buf);
        break;
    }
    case SPYD_VAL_F32: {
        uint32_t u = 0;
        float f = 0.0f;
        if (br_u32(r, &u) != 0) return -1;
        memcpy(&f, &u, 4);
        snprintf(num_buf, sizeof(num_buf), "%.9g", (double)f);
        out->kind = spyd_strdup("F32");
        out->text = spyd_strdup(num_buf);
        break;
    }
    case SPYD_VAL_F64: {
        uint64_t u = 0;
        double d = 0.0;
        if (br_u64(r, &u) != 0) return -1;
        memcpy(&d, &u, 8);
        snprintf(num_buf, sizeof(num_buf), "%.17g", d);
        out->kind = spyd_strdup("F64");
        out->text = spyd_strdup(num_buf);
        break;
    }
    case SPYD_VAL_DECIMAL: {
        const unsigned char *raw16 = NULL;
        uint8_t scale = 0;
        if (br_take(r, 16, &raw16) != 0 || br_u8(r, &scale) != 0 ||
            scale > SPYD_MAX_DECIMAL_SCALE) {
            return -1;
        }
        out->kind = spyd_strdup("Decimal");
        out->text = spyd_format_i128_decimal(raw16, scale);
        break;
    }
    case SPYD_VAL_STRING:
        out->kind = spyd_strdup("String");
        out->text = br_str(r);
        break;
    case SPYD_VAL_TEXT:
        out->kind = spyd_strdup("Text");
        out->text = br_str(r);
        break;
    case SPYD_VAL_BYTES: {
        size_t n = 0;
        const unsigned char *p = NULL;
        if (br_count(r, 1u, &n) != 0 || br_take(r, n, &p) != 0) return -1;
        char *hex = malloc(n * 2u + 1u);
        if (hex == NULL) return -1;
        static const char hx[] = "0123456789abcdef";
        for (size_t i = 0; i < n; i++) {
            hex[i * 2u] = hx[(p[i] >> 4) & 0x0fu];
            hex[i * 2u + 1u] = hx[p[i] & 0x0fu];
        }
        hex[n * 2u] = '\0';
        out->kind = spyd_strdup("Bytes");
        out->text = hex;
        break;
    }
    case SPYD_VAL_TIMESTAMP: {
        uint64_t u = 0;
        if (br_u64(r, &u) != 0) return -1;
        snprintf(num_buf, sizeof(num_buf), "%" PRId64, (int64_t)u);
        out->kind = spyd_strdup("Timestamp");
        out->text = spyd_strdup(num_buf);
        break;
    }
    case SPYD_VAL_DATE: {
        uint32_t u = 0;
        if (br_u32(r, &u) != 0) return -1;
        snprintf(num_buf, sizeof(num_buf), "%" PRId32, (int32_t)u);
        out->kind = spyd_strdup("Date");
        out->text = spyd_strdup(num_buf);
        break;
    }
    case SPYD_VAL_UUID: {
        const unsigned char *u = NULL;
        if (br_take(r, 16, &u) != 0) return -1;
        snprintf(num_buf, sizeof(num_buf),
                 "%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
                 u[0], u[1], u[2], u[3], u[4], u[5], u[6], u[7],
                 u[8], u[9], u[10], u[11], u[12], u[13], u[14], u[15]);
        out->kind = spyd_strdup("UUID");
        out->text = spyd_strdup(num_buf);
        break;
    }
    case SPYD_VAL_JSON:
    case SPYD_VAL_JSON_FALLBACK:
        out->kind = spyd_strdup("Json");
        out->text = br_str(r);
        break;
    case SPYD_VAL_VECTOR: {
        size_t dims = 0;
        if (br_count(r, 4u, &dims) != 0) return -1;
        spyd_strbuf sb = {0};
        if (spyd_strbuf_push(&sb, "[", 1) != 0) return -1;
        for (size_t i = 0; i < dims; i++) {
            uint32_t bits = 0;
            float fv = 0.0f;
            if (br_u32(r, &bits) != 0) { free(sb.data); return -1; }
            memcpy(&fv, &bits, 4);
            int wn = snprintf(num_buf, sizeof(num_buf), "%s%.9g", i > 0 ? "," : "", (double)fv);
            if (wn < 0 || spyd_strbuf_push(&sb, num_buf, (size_t)wn) != 0) {
                free(sb.data);
                return -1;
            }
        }
        if (spyd_strbuf_push(&sb, "]", 1) != 0) { free(sb.data); return -1; }
        out->kind = spyd_strdup("Vector");
        out->text = sb.data;
        break;
    }
    case SPYD_VAL_GEO_POINT: {
        uint64_t latb = 0, lngb = 0;
        double lat = 0.0, lng = 0.0;
        if (br_u64(r, &latb) != 0 || br_u64(r, &lngb) != 0) return -1;
        memcpy(&lat, &latb, 8);
        memcpy(&lng, &lngb, 8);
        snprintf(num_buf, sizeof(num_buf), "%.17g,%.17g", lat, lng);
        out->kind = spyd_strdup("GeoPoint");
        out->text = spyd_strdup(num_buf);
        break;
    }
    case SPYD_VAL_ENUM: {
        uint16_t idx = 0;
        if (br_u16(r, &idx) != 0) return -1;
        snprintf(num_buf, sizeof(num_buf), "%u", (unsigned int)idx);
        out->kind = spyd_strdup("Enum");
        out->text = spyd_strdup(num_buf);
        break;
    }
    case SPYD_VAL_ARRAY: {
        size_t count = 0;
        if (br_count(r, 1u, &count) != 0) return -1;
        spyd_strbuf sb = {0};
        if (spyd_strbuf_push(&sb, "[", 1) != 0) return -1;
        for (size_t i = 0; i < count; i++) {
            spyd_value elem;
            if (br_value(r, &elem, depth + 1u) != 0) {
                free(sb.data);
                return -1;
            }
            if (i > 0 && spyd_strbuf_push(&sb, ",", 1) != 0) {
                free(elem.kind);
                free(elem.text);
                free(sb.data);
                return -1;
            }
            const char *txt = elem.is_null ? "null" : (elem.text ? elem.text : "");
            int ok = spyd_strbuf_push(&sb, txt, strlen(txt));
            free(elem.kind);
            free(elem.text);
            if (ok != 0) {
                free(sb.data);
                return -1;
            }
        }
        if (spyd_strbuf_push(&sb, "]", 1) != 0) { free(sb.data); return -1; }
        out->kind = spyd_strdup("Array");
        out->text = sb.data;
        break;
    }
    default:
        return -1;
    }
    if (out->kind == NULL || out->text == NULL) {
        free(out->kind);
        free(out->text);
        out->kind = NULL;
        out->text = NULL;
        return -1;
    }
    return 0;
}

typedef struct {
    uint8_t opcode;
    uint64_t id;
    uint64_t statement_id;
    int bool_flag;
    uint8_t tx_state;
    char *code;
    char *message;
    spyd_result *result;
    spyd_prepared *prepared;
} spyd_v2_reply;

static void spyd_v2_reply_free_partial(spyd_v2_reply *rep) {
    free(rep->code);
    free(rep->message);
    if (rep->result != NULL) spyd_result_free(rep->result);
    if (rep->prepared != NULL) spyd_prepared_free(rep->prepared);
}

static int spyd_decode_v2_reply(spyd_client *client, const unsigned char *body, size_t len,
                                spyd_v2_reply *rep) {
    memset(rep, 0, sizeof(*rep));
    spyd_bin_reader r = {body, 0u, len};
    if (br_u8(&r, &rep->opcode) != 0) {
        spyd_set_error(client, "empty SPD2 response");
        return -1;
    }
    switch (rep->opcode) {
    case SPYD_RESP_AUTHENTICATED:
        rep->message = br_str(&r);
        if (rep->message == NULL) goto truncated;
        break;
    case SPYD_RESP_PONG:
        break;
    case SPYD_RESP_CANCELLED:
        if (br_u64(&r, &rep->id) != 0 || br_bool(&r, &rep->bool_flag) != 0) goto truncated;
        break;
    case SPYD_RESP_ERROR: {
        int has_id = 0;
        if (br_bool(&r, &has_id) != 0) goto truncated;
        if (has_id && br_u64(&r, &rep->id) != 0) goto truncated;
        rep->code = br_str(&r);
        rep->message = br_str(&r);
        if (rep->code == NULL || rep->message == NULL) goto truncated;
        break;
    }
    case SPYD_RESP_RESULT: {
        spyd_result *res = calloc(1, sizeof(spyd_result));
        if (res == NULL) goto oom;
        uint64_t affected = 0;
        int has_msg = 0;
        if (br_u64(&r, &rep->id) != 0 || br_u64(&r, &affected) != 0 ||
            br_bool(&r, &has_msg) != 0) {
            spyd_result_free(res);
            goto truncated;
        }
        res->affected = affected;
        if (has_msg) {
            res->message = br_str(&r);
            if (res->message == NULL) { spyd_result_free(res); goto truncated; }
        }
        res->columns = br_columns(&r, &res->column_count);
        if (res->columns == NULL && r.pos <= r.len) {
            spyd_result_free(res);
            goto truncated;
        }
        size_t row_count = 0;
        if (br_count(&r, 4u, &row_count) != 0) {
            spyd_result_free(res);
            goto truncated;
        }
        if (row_count > 0) {
            res->rows = calloc(row_count, sizeof(spyd_value *));
            res->row_widths = calloc(row_count, sizeof(size_t));
            if (res->rows == NULL || res->row_widths == NULL) {
                spyd_result_free(res);
                goto oom;
            }
        }
        for (size_t i = 0; i < row_count; i++) {
            size_t cell_count = 0;
            if (br_count(&r, 1u, &cell_count) != 0) {
                spyd_result_free(res);
                goto truncated;
            }
            spyd_value *cells = cell_count ? calloc(cell_count, sizeof(spyd_value)) : NULL;
            if (cell_count && cells == NULL) {
                spyd_result_free(res);
                goto oom;
            }
            res->rows[res->row_count] = cells;
            res->row_widths[res->row_count] = cell_count;
            res->row_count++;
            for (size_t c = 0; c < cell_count; c++) {
                if (br_value(&r, &cells[c], 0u) != 0) {
                    spyd_result_free(res);
                    goto truncated;
                }
            }
        }
        rep->result = res;
        break;
    }
    case SPYD_RESP_STMT_PREPARED: {
        spyd_prepared *prep = calloc(1, sizeof(spyd_prepared));
        if (prep == NULL) goto oom;
        if (br_u64(&r, &rep->id) != 0 || br_u64(&r, &prep->id) != 0 ||
            br_bool(&r, &prep->read_only) != 0) {
            spyd_prepared_free(prep);
            goto truncated;
        }
        prep->columns = br_columns(&r, &prep->column_count);
        if (prep->columns == NULL) {
            spyd_prepared_free(prep);
            goto truncated;
        }
        rep->prepared = prep;
        break;
    }
    case SPYD_RESP_STMT_CLOSED:
        if (br_u64(&r, &rep->id) != 0 || br_bool(&r, &rep->bool_flag) != 0) goto truncated;
        break;
    case SPYD_RESP_DB_SELECTED:
        if (br_u64(&r, &rep->id) != 0) goto truncated;
        rep->message = br_str(&r);
        if (rep->message == NULL) goto truncated;
        break;
    case SPYD_RESP_TX_STATE:
        if (br_u64(&r, &rep->id) != 0 || br_u8(&r, &rep->tx_state) != 0) goto truncated;
        break;
    default:
        spyd_set_error(client, "unknown SPD2 response opcode 0x%02x", rep->opcode);
        spyd_v2_reply_free_partial(rep);
        return -1;
    }
    if (br_rem(&r) != 0) {
        spyd_set_error(client, "trailing %zu bytes in SPD2 frame", br_rem(&r));
        spyd_v2_reply_free_partial(rep);
        return -1;
    }
    return 0;

truncated:
    spyd_set_error(client, "malformed or truncated SPD2 frame");
    spyd_v2_reply_free_partial(rep);
    return -1;
oom:
    spyd_set_error(client, "out of memory decoding SPD2 frame");
    spyd_v2_reply_free_partial(rep);
    return -1;
}

/* --------------------------------------------------- DSN parsing & TLS */

typedef struct {
    char host[256];
    int port;
    char user[256];
    char password[256];
    char database[256];
    int use_tls;
    int explicit_tls_false;
    char ca_path[512];
    char server_name[256];
    int timeout_ms;
} spyd_dsn;

static int spyd_hex_val(char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
}

static int spyd_percent_decode(const char *src, size_t src_len, char *dst, size_t dst_cap) {
    size_t di = 0;
    for (size_t si = 0; si < src_len; si++) {
        char ch = src[si];
        if (ch == '%') {
            if (si + 2 >= src_len) return -1;
            int h = spyd_hex_val(src[si + 1]);
            int l = spyd_hex_val(src[si + 2]);
            if (h < 0 || l < 0) return -1;
            ch = (char)((h << 4) | l);
            si += 2;
        }
        if (di + 1 >= dst_cap) return -1;
        dst[di++] = ch;
    }
    if (di >= dst_cap) return -1;
    dst[di] = '\0';
    return 0;
}

static int spyd_copy_str(char *dst, size_t dst_cap, const char *src, size_t src_len) {
    if (src_len >= dst_cap) return -1;
    if (src_len > 0) memcpy(dst, src, src_len);
    dst[src_len] = '\0';
    return 0;
}

static int spyd_eq_ci(const char *a, const char *b) {
    while (*a && *b) {
        if (tolower((unsigned char)*a) != tolower((unsigned char)*b)) return 0;
        a++;
        b++;
    }
    return *a == '\0' && *b == '\0';
}

static int spyd_parse_dsn(const char *dsn, int default_timeout_ms, spyd_dsn *out) {
    memset(out, 0, sizeof(*out));
    snprintf(out->host, sizeof(out->host), "127.0.0.1");
    out->port = SPYD_DEFAULT_PORT;
    out->timeout_ms = default_timeout_ms;
    if (dsn == NULL || dsn[0] == '\0') return -1;

    const char *at = dsn;
    if (strncmp(at, "spyddb://", 9) == 0) {
        at += 9;
    } else if (strncmp(at, "spydwire://", 11) == 0) {
        at += 11;
    } else if (strstr(at, "://") != NULL) {
        return -1;
    }

    const char *qmark = strchr(at, '?');
    size_t endpoint_len = qmark != NULL ? (size_t)(qmark - at) : strlen(at);

    /* Credentials end at the last '@' inside the endpoint slice before '?' or '/'. */
    const char *slash = memchr(at, '/', endpoint_len);
    size_t auth_search_len = slash != NULL ? (size_t)(slash - at) : endpoint_len;
    const char *last_at = NULL;
    for (size_t i = 0; i < auth_search_len; i++) {
        if (at[i] == '@') last_at = at + i;
    }

    const char *authority = at;
    size_t rest_len = endpoint_len;
    if (last_at != NULL) {
        size_t cred_len = (size_t)(last_at - at);
        const char *colon = memchr(at, ':', cred_len);
        if (colon != NULL) {
            if (spyd_percent_decode(at, (size_t)(colon - at), out->user, sizeof(out->user)) != 0 ||
                spyd_percent_decode(colon + 1, (size_t)(last_at - colon - 1),
                                    out->password, sizeof(out->password)) != 0) {
                return -1;
            }
        } else {
            if (spyd_percent_decode(at, cred_len, out->password, sizeof(out->password)) != 0) {
                return -1;
            }
        }
        authority = last_at + 1;
        rest_len = endpoint_len - cred_len - 1u;
    }

    const char *db_slash = memchr(authority, '/', rest_len);
    size_t hostport_len = db_slash != NULL ? (size_t)(db_slash - authority) : rest_len;
    if (db_slash != NULL && (size_t)(authority + rest_len - (db_slash + 1)) > 0) {
        if (spyd_percent_decode(db_slash + 1,
                                (size_t)(authority + rest_len - (db_slash + 1)),
                                out->database, sizeof(out->database)) != 0) {
            return -1;
        }
    }

    if (hostport_len > 0 && authority[0] == '[') {
        const char *rbracket = memchr(authority, ']', hostport_len);
        if (rbracket == NULL) return -1;
        if (spyd_copy_str(out->host, sizeof(out->host),
                          authority + 1, (size_t)(rbracket - authority - 1)) != 0) {
            return -1;
        }
        if ((size_t)(rbracket + 1 - authority) < hostport_len && rbracket[1] == ':') {
            int p = atoi(rbracket + 2);
            if (p <= 0 || p > 65535) return -1;
            out->port = p;
        }
    } else if (hostport_len > 0) {
        const char *colon = NULL;
        for (size_t i = hostport_len; i > 0; i--) {
            if (authority[i - 1] == ':') {
                colon = authority + i - 1;
                break;
            }
        }
        if (colon != NULL) {
            size_t plen = hostport_len - (size_t)(colon - authority) - 1u;
            char pbuf[16];
            if (plen == 0 || spyd_copy_str(pbuf, sizeof(pbuf), colon + 1, plen) != 0) return -1;
            for (size_t i = 0; i < plen; i++) {
                if (!isdigit((unsigned char)pbuf[i])) return -1;
            }
            int p = atoi(pbuf);
            if (p <= 0 || p > 65535) return -1;
            out->port = p;
            if (colon > authority &&
                spyd_copy_str(out->host, sizeof(out->host),
                              authority, (size_t)(colon - authority)) != 0) {
                return -1;
            }
        } else {
            if (spyd_copy_str(out->host, sizeof(out->host), authority, hostport_len) != 0) {
                return -1;
            }
        }
    }

    if (qmark != NULL) {
        const char *cur = qmark + 1;
        while (*cur) {
            const char *amp = strchr(cur, '&');
            size_t plen = amp != NULL ? (size_t)(amp - cur) : strlen(cur);
            if (plen > 0) {
                const char *eq = memchr(cur, '=', plen);
                if (eq == NULL || eq == cur) return -1;
                char key[64], val[512];
                if (spyd_percent_decode(cur, (size_t)(eq - cur), key, sizeof(key)) != 0 ||
                    spyd_percent_decode(eq + 1, plen - (size_t)(eq - cur) - 1u, val,
                                        sizeof(val)) != 0) {
                    return -1;
                }
                if (strcmp(key, "tls") == 0) {
                    if (spyd_eq_ci(val, "true") || strcmp(val, "1") == 0 ||
                        spyd_eq_ci(val, "yes") || spyd_eq_ci(val, "require")) {
                        out->use_tls = 1;
                    } else if (spyd_eq_ci(val, "false") || strcmp(val, "0") == 0 ||
                               spyd_eq_ci(val, "no")) {
                        out->explicit_tls_false = 1;
                        out->use_tls = 0;
                    } else {
                        return -1;
                    }
                } else if (strcmp(key, "ca") == 0 || strcmp(key, "ca_cert") == 0) {
                    if (val[0] == '\0' || spyd_copy_str(out->ca_path, sizeof(out->ca_path), val,
                                                        strlen(val)) != 0) {
                        return -1;
                    }
                    out->use_tls = 1;
                } else if (strcmp(key, "server_name") == 0) {
                    if (val[0] == '\0' ||
                        spyd_copy_str(out->server_name, sizeof(out->server_name), val,
                                      strlen(val)) != 0) {
                        return -1;
                    }
                } else if (strcmp(key, "token") == 0) {
                    if (spyd_copy_str(out->password, sizeof(out->password), val, strlen(val)) != 0) {
                        return -1;
                    }
                    out->user[0] = '\0';
                } else if (strcmp(key, "user") == 0) {
                    if (spyd_copy_str(out->user, sizeof(out->user), val, strlen(val)) != 0) return -1;
                } else if (strcmp(key, "password") == 0) {
                    if (spyd_copy_str(out->password, sizeof(out->password), val, strlen(val)) != 0) {
                        return -1;
                    }
                } else if (strcmp(key, "timeout") == 0) {
                    double sec = strtod(val, NULL);
                    if (sec >= 0.0) out->timeout_ms = (int)(sec * 1000.0);
                } else {
                    return -1;
                }
            }
            cur = amp != NULL ? amp + 1 : cur + plen;
        }
    }
    if (out->explicit_tls_false && (out->ca_path[0] != '\0' || out->server_name[0] != '\0')) {
        return -1;
    }
    return 0;
}

static int spyd_is_ip_literal(const char *host) {
    struct in_addr v4;
    struct in6_addr v6;
    return inet_pton(AF_INET, host, &v4) == 1 || inet_pton(AF_INET6, host, &v6) == 1;
}

static int spyd_connect_socket(spyd_client *client, const spyd_dsn *dsn) {
    char service[16];
    snprintf(service, sizeof(service), "%d", dsn->port);
    struct addrinfo hints;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    struct addrinfo *found = NULL;
    int status = getaddrinfo(dsn->host, service, &hints, &found);
    if (status != 0) {
        spyd_set_error(client, "cannot resolve %s: %s", dsn->host, gai_strerror(status));
        return -1;
    }
    int fd = -1;
    for (struct addrinfo *address = found; address != NULL; address = address->ai_next) {
        fd = socket(address->ai_family, address->ai_socktype, address->ai_protocol);
        if (fd < 0) continue;
        if (connect(fd, address->ai_addr, address->ai_addrlen) == 0) break;
        close(fd);
        fd = -1;
    }
    freeaddrinfo(found);
    if (fd < 0) {
        spyd_set_error(client, "cannot connect to %s:%d", dsn->host, dsn->port);
        return -1;
    }
    int yes = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));
    if (dsn->timeout_ms > 0) {
        struct timeval tv;
        tv.tv_sec = dsn->timeout_ms / 1000;
        tv.tv_usec = (dsn->timeout_ms % 1000) * 1000;
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    }
    client->fd = fd;

    if (dsn->use_tls) {
        SSL_CTX *ctx = SSL_CTX_new(TLS_client_method());
        if (ctx == NULL) {
            spyd_set_error(client, "cannot create OpenSSL SSL_CTX");
            goto tls_fail;
        }
        SSL_CTX_set_min_proto_version(ctx, TLS1_2_VERSION);
        SSL_CTX_set_verify(ctx, SSL_VERIFY_PEER, NULL);
        if (dsn->ca_path[0] != '\0') {
            if (SSL_CTX_load_verify_locations(ctx, dsn->ca_path, NULL) != 1) {
                unsigned long e = ERR_get_error();
                spyd_set_error(client, "cannot load CA certificate `%s`: %s",
                               dsn->ca_path, ERR_reason_error_string(e));
                SSL_CTX_free(ctx);
                goto tls_fail;
            }
        } else if (SSL_CTX_set_default_verify_paths(ctx) != 1) {
            spyd_set_error(client, "cannot load default OpenSSL CA paths");
            SSL_CTX_free(ctx);
            goto tls_fail;
        }

        SSL *ssl = SSL_new(ctx);
        if (ssl == NULL) {
            spyd_set_error(client, "cannot allocate OpenSSL SSL object");
            SSL_CTX_free(ctx);
            goto tls_fail;
        }
        const char *target_host =
            dsn->server_name[0] != '\0' ? dsn->server_name : dsn->host;
        if (!spyd_is_ip_literal(target_host)) {
            SSL_set_tlsext_host_name(ssl, target_host);
        }
        X509_VERIFY_PARAM *vpm = SSL_get0_param(ssl);
        if (spyd_is_ip_literal(target_host)) {
            if (X509_VERIFY_PARAM_set1_ip_asc(vpm, target_host) != 1) {
                spyd_set_error(client, "invalid TLS IP address `%s`", target_host);
                SSL_free(ssl);
                SSL_CTX_free(ctx);
                goto tls_fail;
            }
        } else {
            if (SSL_set1_host(ssl, target_host) != 1) {
                spyd_set_error(client, "invalid TLS hostname `%s`", target_host);
                SSL_free(ssl);
                SSL_CTX_free(ctx);
                goto tls_fail;
            }
        }
        if (SSL_set_fd(ssl, fd) != 1 || SSL_connect(ssl) != 1) {
            long vr = SSL_get_verify_result(ssl);
            unsigned long e = ERR_get_error();
            if (vr != X509_V_OK) {
                spyd_set_error(client, "TLS certificate verification failed: %s",
                               X509_verify_cert_error_string(vr));
            } else {
                spyd_set_error(client, "TLS handshake failed: %s",
                               e ? ERR_reason_error_string(e) : "I/O error");
            }
            SSL_free(ssl);
            SSL_CTX_free(ctx);
            goto tls_fail;
        }
        client->ssl_ctx = ctx;
        client->ssl = ssl;
    }
    return 0;

tls_fail:
    close(fd);
    client->fd = -1;
    return -1;
}

/* ------------------------------------------------ unified V2 + V1 exchange */

static int spyd_exchange(spyd_client *client, spyd_v2_reply *out_reply) {
    if (spyd_send_out_frame(client) != 0) {
        return -1;
    }
    size_t length = 0;
    int is_v2 = 0;
    unsigned char *body = spyd_read_frame_versioned(client, &length, &is_v2);
    if (body == NULL) {
        return -1;
    }
    if (is_v2) {
        int rc = spyd_decode_v2_reply(client, body, length, out_reply);
        free(body);
        if (rc != 0) {
            client->broken = 1;
            return -1;
        }
        if (out_reply->opcode == SPYD_RESP_ERROR) {
            spyd_set_error(client, "%s",
                           out_reply->message && out_reply->message[0]
                               ? out_reply->message
                               : "the statement failed");
        }
        return 0;
    }
    /* SPD1 fallback decoding. */
    memset(out_reply, 0, sizeof(*out_reply));
    char kind[64], message[512];
    int is_err = 0;
    spyd_result *res = spyd_parse_json_result(client, (const char *)body, kind, sizeof(kind),
                                              message, sizeof(message), &is_err);
    free(body);
    if (res == NULL) {
        return -1;
    }
    if (strcmp(kind, "authenticated") == 0 || strcmp(kind, "scram_authenticated") == 0) {
        out_reply->opcode = SPYD_RESP_AUTHENTICATED;
        spyd_result_free(res);
    } else if (strcmp(kind, "pong") == 0) {
        out_reply->opcode = SPYD_RESP_PONG;
        spyd_result_free(res);
    } else if (strcmp(kind, "error") == 0 || is_err) {
        out_reply->opcode = SPYD_RESP_ERROR;
        out_reply->message = spyd_strdup(message[0] ? message : "the statement failed");
        spyd_set_error(client, "%s", out_reply->message);
        spyd_result_free(res);
    } else {
        out_reply->opcode = SPYD_RESP_RESULT;
        out_reply->result = res;
    }
    return 0;
}

const char *spyd_error(const spyd_client *client) {
    return client == NULL ? "" : client->error;
}

spyd_client *spyd_open(const char *dsn, int timeout_ms) {
    spyd_client *client = calloc(1, sizeof(spyd_client));
    if (client == NULL) {
        return NULL;
    }
    client->fd = -1;
    client->max_frame = SPYD_DEFAULT_MAX_FRAME;
    client->next_id = 1;
    client->read_cap = SPYD_READ_CAP;
    client->read_buf = malloc(client->read_cap);
    if (client->read_buf == NULL) {
        spyd_set_error(client, "out of memory allocating read buffer");
        return client;
    }

    spyd_dsn parsed;
    if (spyd_parse_dsn(dsn, timeout_ms, &parsed) != 0) {
        spyd_set_error(client, "cannot parse the connection string");
        return client;
    }
    if (spyd_connect_socket(client, &parsed) != 0) {
        return client;
    }

    if (spyd_out_reset(client) != 0) {
        spyd_set_error(client, "out of memory");
        return client;
    }
    if (parsed.user[0] != '\0') {
        if (spyd_out_u8(client, SPYD_REQ_AUTH_PASS) != 0 ||
            spyd_out_str(client, parsed.user) != 0 ||
            spyd_out_str(client, parsed.password) != 0) {
            spyd_set_error(client, "out of memory");
            return client;
        }
    } else {
        if (spyd_out_u8(client, SPYD_REQ_AUTH) != 0 ||
            spyd_out_str(client, parsed.password) != 0) {
            spyd_set_error(client, "out of memory");
            return client;
        }
    }
    spyd_v2_reply rep;
    if (spyd_exchange(client, &rep) != 0) {
        return client;
    }
    if (rep.opcode == SPYD_RESP_ERROR) {
        spyd_set_error(client, "authentication refused: %s",
                       rep.message ? rep.message : "");
        spyd_v2_reply_free_partial(&rep);
        if (client->ssl != NULL) {
            SSL_shutdown(client->ssl);
            SSL_free(client->ssl);
            client->ssl = NULL;
        }
        if (client->ssl_ctx != NULL) {
            SSL_CTX_free(client->ssl_ctx);
            client->ssl_ctx = NULL;
        }
        if (client->fd >= 0) {
            close(client->fd);
            client->fd = -1;
        }
        return client;
    }
    spyd_v2_reply_free_partial(&rep);
    spyd_clear_error(client);
    return client;
}

void spyd_close(spyd_client *client) {
    if (client == NULL) {
        return;
    }
    if (client->ssl != NULL) {
        SSL_shutdown(client->ssl);
        SSL_free(client->ssl);
    }
    if (client->ssl_ctx != NULL) {
        SSL_CTX_free(client->ssl_ctx);
    }
    if (client->fd >= 0) {
        close(client->fd);
    }
    free(client->read_buf);
    free(client->out_buf);
    free(client);
}

static int spyd_client_ready(spyd_client *client) {
    if (client == NULL || client->fd < 0 || client->broken) {
        spyd_set_error(client, "connection is closed");
        return 0;
    }
    return 1;
}

spyd_result *spyd_query(spyd_client *client, const char *sql,
                        const char *const *parameters, size_t count) {
    if (!spyd_client_ready(client) || sql == NULL || count > UINT32_MAX) {
        return NULL;
    }
    spyd_clear_error(client);
    if (spyd_out_reset(client) != 0 ||
        spyd_out_u8(client, SPYD_REQ_QUERY) != 0 ||
        spyd_out_u64(client, client->next_id++) != 0 ||
        spyd_out_str(client, sql) != 0 ||
        spyd_out_u32(client, (uint32_t)count) != 0) {
        spyd_set_error(client, "out of memory encoding query");
        return NULL;
    }
    for (size_t i = 0; i < count; i++) {
        if (parameters == NULL || parameters[i] == NULL) {
            if (spyd_out_u8(client, SPYD_VAL_NULL) != 0) {
                spyd_set_error(client, "out of memory");
                return NULL;
            }
        } else {
            if (spyd_out_u8(client, SPYD_VAL_TEXT) != 0 ||
                spyd_out_str(client, parameters[i]) != 0) {
                spyd_set_error(client, "out of memory");
                return NULL;
            }
        }
    }
    spyd_v2_reply rep;
    if (spyd_exchange(client, &rep) != 0) {
        return NULL;
    }
    if (rep.opcode == SPYD_RESP_RESULT) {
        spyd_result *res = rep.result;
        rep.result = NULL;
        spyd_v2_reply_free_partial(&rep);
        return res;
    }
    spyd_v2_reply_free_partial(&rep);
    return NULL;
}

int64_t spyd_execute(spyd_client *client, const char *sql,
                     const char *const *parameters, size_t count) {
    spyd_result *result = spyd_query(client, sql, parameters, count);
    if (result == NULL) {
        return -1;
    }
    uint64_t affected = result->affected;
    spyd_result_free(result);
    return (int64_t)affected;
}

spyd_prepared *spyd_prepare(spyd_client *client, const char *sql) {
    if (!spyd_client_ready(client) || sql == NULL) {
        return NULL;
    }
    spyd_clear_error(client);
    if (spyd_out_reset(client) != 0 ||
        spyd_out_u8(client, SPYD_REQ_PREPARE) != 0 ||
        spyd_out_u64(client, client->next_id++) != 0 ||
        spyd_out_str(client, sql) != 0) {
        spyd_set_error(client, "out of memory");
        return NULL;
    }
    spyd_v2_reply rep;
    if (spyd_exchange(client, &rep) != 0) {
        return NULL;
    }
    if (rep.opcode == SPYD_RESP_STMT_PREPARED) {
        spyd_prepared *prep = rep.prepared;
        rep.prepared = NULL;
        spyd_v2_reply_free_partial(&rep);
        return prep;
    }
    spyd_v2_reply_free_partial(&rep);
    return NULL;
}

void spyd_prepared_free(spyd_prepared *stmt) {
    if (stmt == NULL) {
        return;
    }
    spyd_columns_free(stmt->columns, stmt->column_count);
    free(stmt);
}

spyd_result *spyd_query_prepared(spyd_client *client, const spyd_prepared *stmt,
                                 const char *const *parameters, size_t count) {
    if (!spyd_client_ready(client) || stmt == NULL || count > UINT32_MAX) {
        return NULL;
    }
    spyd_clear_error(client);
    if (spyd_out_reset(client) != 0 ||
        spyd_out_u8(client, SPYD_REQ_EXEC_PREPARED) != 0 ||
        spyd_out_u64(client, client->next_id++) != 0 ||
        spyd_out_u64(client, stmt->id) != 0 ||
        spyd_out_u32(client, (uint32_t)count) != 0) {
        spyd_set_error(client, "out of memory");
        return NULL;
    }
    for (size_t i = 0; i < count; i++) {
        if (parameters == NULL || parameters[i] == NULL) {
            if (spyd_out_u8(client, SPYD_VAL_NULL) != 0) return NULL;
        } else {
            if (spyd_out_u8(client, SPYD_VAL_TEXT) != 0 ||
                spyd_out_str(client, parameters[i]) != 0) {
                return NULL;
            }
        }
    }
    spyd_v2_reply rep;
    if (spyd_exchange(client, &rep) != 0) {
        return NULL;
    }
    if (rep.opcode == SPYD_RESP_RESULT) {
        spyd_result *res = rep.result;
        rep.result = NULL;
        spyd_v2_reply_free_partial(&rep);
        return res;
    }
    spyd_v2_reply_free_partial(&rep);
    return NULL;
}

int64_t spyd_execute_prepared(spyd_client *client, const spyd_prepared *stmt,
                              const char *const *parameters, size_t count) {
    spyd_result *result = spyd_query_prepared(client, stmt, parameters, count);
    if (result == NULL) {
        return -1;
    }
    uint64_t affected = result->affected;
    spyd_result_free(result);
    return (int64_t)affected;
}

int spyd_close_prepared(spyd_client *client, const spyd_prepared *stmt) {
    if (!spyd_client_ready(client) || stmt == NULL) {
        return -1;
    }
    spyd_clear_error(client);
    if (spyd_out_reset(client) != 0 ||
        spyd_out_u8(client, SPYD_REQ_CLOSE_PREPARED) != 0 ||
        spyd_out_u64(client, client->next_id++) != 0 ||
        spyd_out_u64(client, stmt->id) != 0) {
        return -1;
    }
    spyd_v2_reply rep;
    if (spyd_exchange(client, &rep) != 0) {
        return -1;
    }
    int out = (rep.opcode == SPYD_RESP_STMT_CLOSED) ? rep.bool_flag : -1;
    spyd_v2_reply_free_partial(&rep);
    return out;
}

int spyd_use_database(spyd_client *client, const char *database) {
    if (!spyd_client_ready(client) || database == NULL) {
        return -1;
    }
    spyd_clear_error(client);
    if (spyd_out_reset(client) != 0 ||
        spyd_out_u8(client, SPYD_REQ_USE_DB) != 0 ||
        spyd_out_u64(client, client->next_id++) != 0 ||
        spyd_out_str(client, database) != 0) {
        return -1;
    }
    spyd_v2_reply rep;
    if (spyd_exchange(client, &rep) != 0) {
        return -1;
    }
    int ok = (rep.opcode == SPYD_RESP_DB_SELECTED) ? 0 : -1;
    spyd_v2_reply_free_partial(&rep);
    return ok;
}

static int spyd_tx_cmd(spyd_client *client, uint8_t opcode, uint8_t expected_state) {
    if (!spyd_client_ready(client)) {
        return -1;
    }
    spyd_clear_error(client);
    if (spyd_out_reset(client) != 0 ||
        spyd_out_u8(client, opcode) != 0 ||
        spyd_out_u64(client, client->next_id++) != 0) {
        return -1;
    }
    spyd_v2_reply rep;
    if (spyd_exchange(client, &rep) != 0) {
        return -1;
    }
    int ok = (rep.opcode == SPYD_RESP_TX_STATE && rep.tx_state == expected_state) ? 0 : -1;
    spyd_v2_reply_free_partial(&rep);
    return ok;
}

int spyd_begin(spyd_client *client) {
    return spyd_tx_cmd(client, SPYD_REQ_BEGIN_TX, 1);
}

int spyd_commit(spyd_client *client) {
    return spyd_tx_cmd(client, SPYD_REQ_COMMIT_TX, 2);
}

int spyd_rollback(spyd_client *client) {
    return spyd_tx_cmd(client, SPYD_REQ_ROLLBACK_TX, 3);
}

int spyd_ping(spyd_client *client) {
    if (!spyd_client_ready(client)) {
        return -1;
    }
    spyd_clear_error(client);
    if (spyd_out_reset(client) != 0 || spyd_out_u8(client, SPYD_REQ_PING) != 0) {
        return -1;
    }
    spyd_v2_reply rep;
    if (spyd_exchange(client, &rep) != 0) {
        return -1;
    }
    int ok = (rep.opcode == SPYD_RESP_PONG) ? 0 : -1;
    spyd_v2_reply_free_partial(&rep);
    return ok;
}

int spyd_cancel(spyd_client *client, uint64_t query_id) {
    if (!spyd_client_ready(client)) {
        return -1;
    }
    spyd_clear_error(client);
    if (spyd_out_reset(client) != 0 ||
        spyd_out_u8(client, SPYD_REQ_CANCEL) != 0 ||
        spyd_out_u64(client, query_id) != 0) {
        return -1;
    }
    spyd_v2_reply rep;
    if (spyd_exchange(client, &rep) != 0) {
        return -1;
    }
    int found = (rep.opcode == SPYD_RESP_CANCELLED) ? rep.bool_flag : -1;
    spyd_v2_reply_free_partial(&rep);
    return found;
}

void spyd_result_free(spyd_result *result) {
    if (result == NULL) {
        return;
    }
    spyd_columns_free(result->columns, result->column_count);
    for (size_t row = 0; row < result->row_count; row++) {
        spyd_values_free(result->rows[row], result->row_widths[row]);
    }
    free(result->rows);
    free(result->row_widths);
    free(result->message);
    free(result);
}

size_t spyd_row_count(const spyd_result *result) {
    return result == NULL ? 0 : result->row_count;
}

size_t spyd_column_count(const spyd_result *result) {
    return result == NULL ? 0 : result->column_count;
}

const char *spyd_column_name(const spyd_result *result, size_t column) {
    if (result == NULL || column >= result->column_count ||
        result->columns[column].name == NULL) {
        return "";
    }
    return result->columns[column].name;
}

const char *spyd_column_type(const spyd_result *result, size_t column) {
    if (result == NULL || column >= result->column_count ||
        result->columns[column].data_type == NULL) {
        return "";
    }
    return result->columns[column].data_type;
}

const spyd_value *spyd_value_at(const spyd_result *result, size_t row, size_t column) {
    if (result == NULL || row >= result->row_count || column >= result->row_widths[row]) {
        return NULL;
    }
    return &result->rows[row][column];
}

const char *spyd_value_kind(const spyd_value *value) {
    return value == NULL || value->kind == NULL ? "Null" : value->kind;
}

const char *spyd_value_text(const spyd_value *value) {
    return value == NULL || value->text == NULL ? "" : value->text;
}

int spyd_value_is_null(const spyd_value *value) {
    return value == NULL || value->is_null;
}

uint64_t spyd_affected(const spyd_result *result) {
    return result == NULL ? 0 : result->affected;
}
