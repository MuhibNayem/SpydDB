package dev.spyddb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class SpydTypeTest {
    @Test
    void parsesTheScalarTypes() {
        assertEquals(SpydType.Kind.U64, SpydType.parse("U64").kind());
        assertEquals(SpydType.Kind.I64, SpydType.parse("I64").kind());
        assertEquals(SpydType.Kind.BOOL, SpydType.parse("Bool").kind());
        assertEquals(SpydType.Kind.F64, SpydType.parse("F64").kind());
        assertEquals(SpydType.Kind.TIMESTAMP, SpydType.parse("Timestamp").kind());
    }

    @Test
    void parsesStringDecimalVectorAndEnum() {
        SpydType string = SpydType.parse("String { max_len: Some(40) }");
        assertEquals(SpydType.Kind.STRING, string.kind());
        assertEquals(40, string.length());

        SpydType decimal = SpydType.parse("Decimal { precision: 12, scale: 2 }");
        assertEquals(SpydType.Kind.DECIMAL, decimal.kind());
        assertEquals(12, decimal.precision());
        assertEquals(2, decimal.scale());

        SpydType vector = SpydType.parse("Vector { dimensions: 3 }");
        assertEquals(SpydType.Kind.VECTOR, vector.kind());
        assertEquals(3, vector.dimensions());

        SpydType enumerated = SpydType.parse("Enum { variants: [\"a\", \"b\"] }");
        assertEquals(SpydType.Kind.ENUM, enumerated.kind());
        assertEquals(2, enumerated.variants().size());
        assertEquals("b", enumerated.variants().get(1));
    }

    @Test
    void anUnknownTypeIsKeptVerbatim() {
        SpydType unknown = SpydType.parse("Future { x: 1 }");
        assertEquals(SpydType.Kind.UNKNOWN, unknown.kind());
        assertEquals("Future { x: 1 }", unknown.raw());
        assertTrue(!unknown.isText());
    }
}
