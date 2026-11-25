package spyddb

import (
	"bufio"
	"bytes"
	"math"
	"testing"
	"time"
)

func TestSPD2BinaryCodecRoundTripAndSafety(t *testing.T) {
	w := newBinaryWriter(256)
	ts := time.Date(2026, 11, 25, 12, 30, 45, 123000, time.UTC)
	frame, err := w.encodeQuery(42, "items | where id == $1", []any{
		uint64(18446744073709551615),
		int64(-99),
		true,
		float32(1.25),
		float64(3.5),
		"hello",
		[]byte{1, 2, 255},
		ts,
		Decimal{Mantissa: "-12345", Scale: 2},
		GeoPoint{Lat: 23.81, Lng: 90.41},
		[]float32{0.5, 1.5},
	})
	if err != nil {
		t.Fatalf("encodeQuery: %v", err)
	}
	if !bytes.Equal(frame[:4], MagicV2[:]) {
		t.Fatalf("expected SPD2 magic, got %x", frame[:4])
	}

	// Build a synthetic SPD2 Response::Result and round-trip through readFrameVersioned + decodeReplyV2.
	rw := newBinaryWriter(256)
	rw.reset()
	rw.u8(respResult)
	rw.u64(42)
	rw.u64(1)
	rw.u8(1)
	_ = rw.str("1 row")
	rw.u32(3)
	_ = rw.str("id")
	_ = rw.str("U64")
	_ = rw.str("price")
	_ = rw.str("Decimal { precision: 10, scale: 2 }")
	_ = rw.str("uid")
	_ = rw.str("Uuid")
	rw.u32(1)
	rw.u32(3)
	rw.u8(valU64)
	rw.u64(math.MaxUint64)
	_ = rw.encodeDecimal(Decimal{Mantissa: "-1999", Scale: 2})
	rw.u8(valUUID)
	rw.buf = append(rw.buf, 0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xbb)
	respFrame := rw.finishFrame()

	isV2, body, err := readFrameVersioned(bufio.NewReader(bytes.NewReader(respFrame)), 1024*1024)
	if err != nil || !isV2 {
		t.Fatalf("readFrameVersioned: isV2=%v err=%v", isV2, err)
	}
	rep, err := decodeReplyV2(body)
	if err != nil {
		t.Fatalf("decodeReplyV2: %v", err)
	}
	if rep.ID != 42 || rep.Affected != 1 || rep.Message != "1 row" || len(rep.Rows) != 1 {
		t.Fatalf("unexpected reply: %+v", rep)
	}
	if u, ok := rep.Rows[0][0].AsUint64(); !ok || u != math.MaxUint64 {
		t.Fatalf("u64 failed: %v %v", u, ok)
	}
	if _, ok := rep.Rows[0][0].AsInt64(); ok {
		t.Fatal("u64 MaxUint64 must not convert to int64")
	}
	if d, ok := rep.Rows[0][1].AsDecimal(); !ok || d.String() != "-19.99" {
		t.Fatalf("decimal failed: %v %v", d, ok)
	}
	if s, ok := rep.Rows[0][2].AsString(); !ok || s != "aa000000-0000-0000-0000-0000000000bb" {
		t.Fatalf("uuid failed: %q %v", s, ok)
	}

	// Trailing bytes must fail closed.
	if _, err := decodeReplyV2([]byte{respPong, 0x01}); err == nil {
		t.Fatal("expected error on trailing bytes")
	}
	// Invalid boolean byte must fail closed.
	if _, err := decodeReplyV2([]byte{respCancelled, 0, 0, 0, 0, 0, 0, 0, 1, 2}); err == nil {
		t.Fatal("expected error on invalid boolean byte")
	}
	// Exceeding max frame bound must fail closed before allocation.
	if _, _, err := readFrameVersioned(bufio.NewReader(bytes.NewReader(respFrame)), 4); err == nil {
		t.Fatal("expected error on oversized frame")
	}
}
