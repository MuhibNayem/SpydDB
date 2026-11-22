package dev.sonicdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class SonicTypeTest {
    @Test
    void parsesTheScalarTypes() {
        assertEquals(SonicType.Kind.U64, SonicType.parse("U64").kind());
        assertEquals(SonicType.Kind.I64, SonicType.parse("I64").kind());
        assertEquals(SonicType.Kind.BOOL, SonicType.parse("Bool").kind());
        assertEquals(SonicType.Kind.F64, SonicType.parse("F64").kind());
        assertEquals(SonicType.Kind.TIMESTAMP, SonicType.parse("Timestamp").kind());
    }

    @Test
    void parsesStringDecimalVectorAndEnum() {
        SonicType string = SonicType.parse("String { max_len: Some(40) }");
        assertEquals(SonicType.Kind.STRING, string.kind());
        assertEquals(40, string.length());

        SonicType decimal = SonicType.parse("Decimal { precision: 12, scale: 2 }");
        assertEquals(SonicType.Kind.DECIMAL, decimal.kind());
        assertEquals(12, decimal.precision());
        assertEquals(2, decimal.scale());

        SonicType vector = SonicType.parse("Vector { dimensions: 3 }");
        assertEquals(SonicType.Kind.VECTOR, vector.kind());
        assertEquals(3, vector.dimensions());

        SonicType enumerated = SonicType.parse("Enum { variants: [\"a\", \"b\"] }");
        assertEquals(SonicType.Kind.ENUM, enumerated.kind());
        assertEquals(2, enumerated.variants().size());
        assertEquals("b", enumerated.variants().get(1));
    }

    @Test
    void anUnknownTypeIsKeptVerbatim() {
        SonicType unknown = SonicType.parse("Future { x: 1 }");
        assertEquals(SonicType.Kind.UNKNOWN, unknown.kind());
        assertEquals("Future { x: 1 }", unknown.raw());
        assertTrue(!unknown.isText());
    }
}
