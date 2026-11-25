package dev.spyddb;

import com.fasterxml.jackson.core.JsonEncoding;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;

import java.io.ByteArrayOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/** The JSON codec of the client. It never builds an intermediate tree. */
final class SpydJson {
    static final JsonFactory FACTORY = new JsonFactory();

    private SpydJson() {}

    interface RowSink {
        void accept(SpydRow row);
    }

    record Parsed(
            long queryId,
            List<SpydColumn> columns,
            List<SpydRow> rows,
            long affected,
            String message,
            long elapsedMillis) {}

    record ErrorInfo(String code, String message, String requestId, Long queryId) {}

    record PreparedInfo(long statementId, boolean readOnly) {}

    static byte[] request(String sql, List<SpydValue> parameters, long queryId) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream(256);
        try (JsonGenerator generator = FACTORY.createGenerator(out, JsonEncoding.UTF8)) {
            generator.writeStartObject();
            generator.writeStringField("sql", sql);
            generator.writeArrayFieldStart("parameters");
            for (SpydValue parameter : parameters) {
                parameter.encode(generator);
            }
            generator.writeEndArray();
            generator.writeNumberField("query_id", queryId);
            generator.writeEndObject();
        }
        return out.toByteArray();
    }

    static byte[] prepareRequest(String sql) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream(128);
        try (JsonGenerator generator = FACTORY.createGenerator(out, JsonEncoding.UTF8)) {
            generator.writeStartObject();
            generator.writeStringField("sql", sql);
            generator.writeEndObject();
        }
        return out.toByteArray();
    }

    static byte[] executeRequest(
            long statementId, List<SpydValue> parameters, long queryId) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream(256);
        try (JsonGenerator generator = FACTORY.createGenerator(out, JsonEncoding.UTF8)) {
            generator.writeStartObject();
            generator.writeNumberField("statement_id", statementId);
            generator.writeArrayFieldStart("parameters");
            for (SpydValue parameter : parameters) {
                parameter.encode(generator);
            }
            generator.writeEndArray();
            generator.writeNumberField("query_id", queryId);
            generator.writeEndObject();
        }
        return out.toByteArray();
    }

    static PreparedInfo parsePrepared(InputStream input, long maxBytes) throws IOException {
        try (InputStream body = new LimitedInputStream(input, maxBytes);
                JsonParser parser = FACTORY.createParser(body)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                throw new IOException("the prepare response is not a JSON object");
            }
            long statementId = 0;
            boolean readOnly = false;
            while (parser.nextToken() == JsonToken.FIELD_NAME) {
                String field = parser.getCurrentName();
                parser.nextToken();
                switch (field) {
                    case "statement_id" -> statementId = parser.getLongValue();
                    case "read_only" -> readOnly = parser.getBooleanValue();
                    default -> parser.skipChildren();
                }
            }
            if (statementId <= 0) {
                throw new IOException("the prepare response has no statement_id");
            }
            return new PreparedInfo(statementId, readOnly);
        }
    }

    static Parsed parse(InputStream input, long maxBytes, RowSink sink) throws IOException {
        try (InputStream body = new LimitedInputStream(input, maxBytes);
                JsonParser parser = FACTORY.createParser(body)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                throw new IOException("the response is not a JSON object");
            }
            long queryId = -1;
            List<SpydColumn> columns = null;
            ColumnIndex index = null;
            List<SpydRow> rows = sink == null ? new ArrayList<>() : null;
            long affected = 0;
            String message = null;
            long elapsed = 0;
            while (parser.nextToken() == JsonToken.FIELD_NAME) {
                String field = parser.getCurrentName();
                parser.nextToken();
                switch (field) {
                    case "query_id" -> queryId = parser.getLongValue();
                    case "columns" -> {
                        columns = readColumns(parser);
                        index = new ColumnIndex(columns);
                    }
                    case "rows" -> {
                        if (index == null) {
                            throw new IOException("the response holds rows before columns");
                        }
                        readRows(parser, index, sink, rows);
                    }
                    case "affected" -> affected = parser.getLongValue();
                    case "message" -> message =
                            parser.currentToken() == JsonToken.VALUE_NULL ? null : parser.getText();
                    case "elapsed_ms" -> elapsed = parser.getLongValue();
                    default -> parser.skipChildren();
                }
            }
            if (queryId < 0) {
                throw new IOException("the response has no query_id");
            }
            return new Parsed(
                    queryId,
                    columns == null ? List.of() : columns,
                    rows == null ? List.of() : rows,
                    affected,
                    message,
                    elapsed);
        }
    }

    private static List<SpydColumn> readColumns(JsonParser parser) throws IOException {
        if (parser.currentToken() != JsonToken.START_ARRAY) {
            throw new IOException("columns is not an array");
        }
        List<SpydColumn> columns = new ArrayList<>();
        while (parser.nextToken() == JsonToken.START_OBJECT) {
            String name = "";
            String type = "";
            while (parser.nextToken() == JsonToken.FIELD_NAME) {
                String field = parser.getCurrentName();
                parser.nextToken();
                if ("name".equals(field)) {
                    name = parser.getText();
                } else if ("data_type".equals(field)) {
                    type = parser.getText();
                } else {
                    parser.skipChildren();
                }
            }
            columns.add(new SpydColumn(name, SpydType.parse(type)));
        }
        return columns;
    }

    private static void readRows(
            JsonParser parser, ColumnIndex index, RowSink sink, List<SpydRow> rows) throws IOException {
        if (parser.currentToken() != JsonToken.START_ARRAY) {
            throw new IOException("rows is not an array");
        }
        List<SpydColumn> columns = index.columns();
        while (parser.nextToken() == JsonToken.START_ARRAY) {
            List<SpydValue> values = new ArrayList<>(columns.size());
            int column = 0;
            while (parser.nextToken() != JsonToken.END_ARRAY) {
                SpydType columnType = column < columns.size() ? columns.get(column).type() : null;
                values.add(SpydValue.decode(parser, columnType));
                column++;
            }
            SpydRow row = new SpydRow(values, index);
            if (sink != null) {
                sink.accept(row);
            } else {
                rows.add(row);
            }
        }
    }

    static SpydCatalog catalog(InputStream input, long maxBytes) throws IOException {
        try (InputStream body = new LimitedInputStream(input, maxBytes);
                JsonParser parser = FACTORY.createParser(body)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                throw new IOException("the catalog is not an object");
            }
            List<SpydCatalog.Table> tables = new ArrayList<>();
            while (parser.nextToken() == JsonToken.FIELD_NAME) {
                String field = parser.getCurrentName();
                parser.nextToken();
                if ("collections".equals(field)) {
                    readTables(parser, tables);
                } else {
                    parser.skipChildren();
                }
            }
            return new SpydCatalog(tables);
        }
    }

    private static void readTables(JsonParser parser, List<SpydCatalog.Table> tables)
            throws IOException {
        if (parser.currentToken() != JsonToken.START_ARRAY) {
            throw new IOException("collections is not an array");
        }
        while (parser.nextToken() == JsonToken.START_OBJECT) {
            String name = "";
            List<SpydCatalog.Field> fields = List.of();
            List<SpydCatalog.Index> indexes = List.of();
            while (parser.nextToken() == JsonToken.FIELD_NAME) {
                String field = parser.getCurrentName();
                parser.nextToken();
                switch (field) {
                    case "name" -> name = parser.getText();
                    case "fields" -> fields = readFields(parser);
                    case "indexes" -> indexes = readIndexes(parser);
                    default -> parser.skipChildren();
                }
            }
            tables.add(new SpydCatalog.Table(name, fields, indexes));
        }
    }

    private static List<SpydCatalog.Field> readFields(JsonParser parser) throws IOException {
        if (parser.currentToken() != JsonToken.START_ARRAY) {
            throw new IOException("fields is not an array");
        }
        List<SpydCatalog.Field> fields = new ArrayList<>();
        while (parser.nextToken() == JsonToken.START_OBJECT) {
            String name = "";
            SpydType type = SpydType.parse("");
            boolean nullable = true;
            boolean primaryKey = false;
            boolean autoIncrement = false;
            boolean encrypted = false;
            while (parser.nextToken() == JsonToken.FIELD_NAME) {
                String field = parser.getCurrentName();
                parser.nextToken();
                switch (field) {
                    case "name" -> name = parser.getText();
                    case "data_type" -> type = SpydType.parse(parser.getText());
                    case "nullable" -> nullable = parser.getBooleanValue();
                    case "primary_key" -> primaryKey = parser.getBooleanValue();
                    case "auto_increment" -> autoIncrement = parser.getBooleanValue();
                    case "encrypted" -> encrypted = parser.getBooleanValue();
                    default -> parser.skipChildren();
                }
            }
            fields.add(new SpydCatalog.Field(
                    name, type, nullable, primaryKey, autoIncrement, encrypted));
        }
        return fields;
    }

    private static List<SpydCatalog.Index> readIndexes(JsonParser parser) throws IOException {
        if (parser.currentToken() != JsonToken.START_ARRAY) {
            throw new IOException("indexes is not an array");
        }
        List<SpydCatalog.Index> indexes = new ArrayList<>();
        while (parser.nextToken() == JsonToken.START_OBJECT) {
            String name = "";
            List<String> fields = List.of();
            boolean unique = false;
            String kind = "";
            boolean building = false;
            while (parser.nextToken() == JsonToken.FIELD_NAME) {
                String field = parser.getCurrentName();
                parser.nextToken();
                switch (field) {
                    case "name" -> name = parser.getText();
                    case "fields" -> fields = readStrings(parser);
                    case "unique" -> unique = parser.getBooleanValue();
                    case "kind" -> kind = parser.getText();
                    case "building" -> building = parser.getBooleanValue();
                    default -> parser.skipChildren();
                }
            }
            indexes.add(new SpydCatalog.Index(name, fields, unique, kind, building));
        }
        return indexes;
    }

    private static List<String> readStrings(JsonParser parser) throws IOException {
        if (parser.currentToken() != JsonToken.START_ARRAY) {
            throw new IOException("the field list is not an array");
        }
        List<String> values = new ArrayList<>();
        while (parser.nextToken() != JsonToken.END_ARRAY) {
            values.add(parser.getText());
        }
        return values;
    }

    static SpydHealth health(InputStream input, long maxBytes) throws IOException {
        try (InputStream body = new LimitedInputStream(input, maxBytes);
                JsonParser parser = FACTORY.createParser(body)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                throw new IOException("health is not an object");
            }
            String status = "";
            boolean draining = false;
            String storage = "";
            String version = "";
            while (parser.nextToken() == JsonToken.FIELD_NAME) {
                String field = parser.getCurrentName();
                parser.nextToken();
                switch (field) {
                    case "status" -> status = parser.getText();
                    case "draining" -> draining = parser.getBooleanValue();
                    case "storage" -> storage = parser.getText();
                    case "version" -> version = parser.getText();
                    default -> parser.skipChildren();
                }
            }
            return new SpydHealth(status, draining, storage, version);
        }
    }

    static ErrorInfo error(InputStream input, long maxBytes, String fallbackRequestId) {
        String raw;
        try {
            raw = readRaw(input, maxBytes);
        } catch (IOException error) {
            return new ErrorInfo("client_protocol_error", "the error body cannot be read", fallbackRequestId, null);
        }
        try (JsonParser parser = FACTORY.createParser(raw)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                return new ErrorInfo("client_protocol_error", truncate(raw), fallbackRequestId, null);
            }
            String code = "client_protocol_error";
            String message = truncate(raw);
            String requestId = fallbackRequestId;
            Long queryId = null;
            while (parser.nextToken() == JsonToken.FIELD_NAME) {
                String field = parser.getCurrentName();
                parser.nextToken();
                switch (field) {
                    case "error" -> {
                        while (parser.nextToken() == JsonToken.FIELD_NAME) {
                            String inner = parser.getCurrentName();
                            parser.nextToken();
                            if ("code".equals(inner)) {
                                code = parser.getText();
                            } else if ("message".equals(inner)) {
                                message = parser.getText();
                            } else {
                                parser.skipChildren();
                            }
                        }
                    }
                    case "request_id" -> requestId = parser.getText();
                    case "query_id" -> queryId = parser.getLongValue();
                    default -> parser.skipChildren();
                }
            }
            return new ErrorInfo(code, message, requestId, queryId);
        } catch (IOException error) {
            return new ErrorInfo("client_protocol_error", truncate(raw), fallbackRequestId, null);
        }
    }

    static String readRaw(InputStream input, long maxBytes) throws IOException {
        try (InputStream body = new LimitedInputStream(input, maxBytes);
                ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            byte[] buffer = new byte[8192];
            int read;
            while ((read = body.read(buffer)) != -1) {
                out.write(buffer, 0, read);
            }
            return out.toString(StandardCharsets.UTF_8);
        }
    }

    private static String truncate(String text) {
        if (text == null) {
            return "";
        }
        return text.length() <= 512 ? text : text.substring(0, 512);
    }

    static final class TooLargeException extends IOException {
        TooLargeException(long limit) {
            super("the response exceeds " + limit + " bytes");
        }
    }

    private static final class LimitedInputStream extends FilterInputStream {
        private long remaining;

        LimitedInputStream(InputStream input, long limit) {
            super(input);
            this.remaining = limit;
        }

        private void charge(long bytes) throws IOException {
            if (bytes > remaining) {
                throw new TooLargeException(remaining);
            }
            remaining -= bytes;
        }

        @Override
        public int read() throws IOException {
            int value = super.read();
            if (value >= 0) {
                charge(1);
            }
            return value;
        }

        @Override
        public int read(byte[] buffer, int offset, int length) throws IOException {
            int read = super.read(buffer, offset, length);
            if (read > 0) {
                charge(read);
            }
            return read;
        }
    }
}
