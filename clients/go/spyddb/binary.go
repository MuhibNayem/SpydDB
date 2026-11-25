package spyddb

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"math/big"
	"strings"
	"time"
)

// MagicV2 identifies a canonical SpydWire v2 binary frame.
var MagicV2 = [4]byte{'S', 'P', 'D', '2'}

const (
	maxBinaryDepth  = 32
	maxDecimalScale = 38
)

// Request opcodes.
const (
	reqAuthenticate         byte = 0x01
	reqAuthenticatePassword byte = 0x02
	reqAuthenticateKerberos byte = 0x03
	reqStartScram           byte = 0x04
	reqScramProof           byte = 0x05
	reqPing                 byte = 0x10
	reqCancel               byte = 0x11
	reqQuery                byte = 0x12
	reqPrepareStatement     byte = 0x13
	reqExecutePrepared      byte = 0x14
	reqClosePrepared        byte = 0x15
	reqUseDatabase          byte = 0x16
	reqBeginTransaction     byte = 0x17
	reqCommitTransaction    byte = 0x18
	reqRollbackTransaction  byte = 0x19
)

// Response opcodes.
const (
	respAuthenticated       byte = 0x81
	respScramChallenge      byte = 0x82
	respScramAuthenticated  byte = 0x83
	respPong                byte = 0x84
	respCancelled           byte = 0x85
	respError               byte = 0x86
	respResult              byte = 0x87
	respStatementPrepared   byte = 0x88
	respStatementClosed     byte = 0x89
	respDatabaseSelected    byte = 0x8A
	respTransactionState    byte = 0x8B
	respPrepared2PC         byte = 0x90
	respDecided2PC          byte = 0x91
	respApplied2PC          byte = 0x92
)

// Value tags.
const (
	valNull         byte = 0x00
	valBool         byte = 0x01
	valU8           byte = 0x02
	valU16          byte = 0x03
	valU32          byte = 0x04
	valU64          byte = 0x05
	valI8           byte = 0x06
	valI16          byte = 0x07
	valI32          byte = 0x08
	valI64          byte = 0x09
	valF32          byte = 0x0A
	valF64          byte = 0x0B
	valDecimal      byte = 0x0C
	valString       byte = 0x0D
	valText         byte = 0x0E
	valBytes        byte = 0x0F
	valTimestamp    byte = 0x10
	valDate         byte = 0x11
	valUUID         byte = 0x12
	valJson         byte = 0x13
	valVector       byte = 0x14
	valGeoPoint     byte = 0x15
	valEnum         byte = 0x16
	valArray        byte = 0x17
	valJsonFallback byte = 0x18
)

var (
	minI128 = new(big.Int).Neg(new(big.Int).Lsh(big.NewInt(1), 127))
	maxI128 = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 127), big.NewInt(1))
	two128  = new(big.Int).Lsh(big.NewInt(1), 128)
)

// GeoPoint represents a WGS-84 geographic coordinate.
type GeoPoint struct {
	Lat float64
	Lng float64
}

type binaryWriter struct {
	buf []byte
}

func newBinaryWriter(capacity int) binaryWriter {
	return binaryWriter{buf: make([]byte, HeaderBytes, max(HeaderBytes+64, capacity))}
}

func (w *binaryWriter) reset() {
	if cap(w.buf) < HeaderBytes {
		w.buf = make([]byte, HeaderBytes, 512)
	} else {
		w.buf = w.buf[:HeaderBytes]
	}
}

func (w *binaryWriter) u8(v byte) {
	w.buf = append(w.buf, v)
}

func (w *binaryWriter) u16(v uint16) {
	w.buf = binary.BigEndian.AppendUint16(w.buf, v)
}

func (w *binaryWriter) u32(v uint32) {
	w.buf = binary.BigEndian.AppendUint32(w.buf, v)
}

func (w *binaryWriter) u64(v uint64) {
	w.buf = binary.BigEndian.AppendUint64(w.buf, v)
}

func (w *binaryWriter) i128(v *big.Int) error {
	if v.Cmp(minI128) < 0 || v.Cmp(maxI128) > 0 {
		return errors.New("spyddb: decimal mantissa exceeds 128-bit range")
	}
	u := new(big.Int).Set(v)
	if u.Sign() < 0 {
		u.Add(u, two128)
	}
	var out [16]byte
	u.FillBytes(out[:])
	w.buf = append(w.buf, out[:]...)
	return nil
}

func (w *binaryWriter) str(s string) error {
	if len(s) > math.MaxUint32 {
		return errors.New("spyddb: string exceeds u32 max length")
	}
	w.u32(uint32(len(s)))
	w.buf = append(w.buf, s...)
	return nil
}

func (w *binaryWriter) bytes(b []byte) error {
	if len(b) > math.MaxUint32 {
		return errors.New("spyddb: byte slice exceeds u32 max length")
	}
	w.u32(uint32(len(b)))
	w.buf = append(w.buf, b...)
	return nil
}

func (w *binaryWriter) encodeValue(v any, depth int) error {
	if depth > maxBinaryDepth {
		return fmt.Errorf("spyddb: parameter nesting exceeds depth %d", maxBinaryDepth)
	}
	switch x := v.(type) {
	case nil:
		w.u8(valNull)
	case Value:
		return w.encodeTagged(x, depth)
	case bool:
		w.u8(valBool)
		if x {
			w.u8(1)
		} else {
			w.u8(0)
		}
	case int:
		w.u8(valI64)
		w.u64(uint64(x))
	case int8:
		w.u8(valI8)
		w.u8(byte(x))
	case int16:
		w.u8(valI16)
		w.u16(uint16(x))
	case int32:
		w.u8(valI32)
		w.u32(uint32(x))
	case int64:
		w.u8(valI64)
		w.u64(uint64(x))
	case uint:
		w.u8(valU64)
		w.u64(uint64(x))
	case uint8:
		w.u8(valU8)
		w.u8(x)
	case uint16:
		w.u8(valU16)
		w.u16(x)
	case uint32:
		w.u8(valU32)
		w.u32(x)
	case uint64:
		w.u8(valU64)
		w.u64(x)
	case float32:
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return errors.New("spyddb: cannot bind non-finite float32")
		}
		w.u8(valF32)
		w.u32(math.Float32bits(x))
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return errors.New("spyddb: cannot bind non-finite float64")
		}
		w.u8(valF64)
		w.u64(math.Float64bits(x))
	case string:
		w.u8(valText)
		return w.str(x)
	case []byte:
		w.u8(valBytes)
		return w.bytes(x)
	case time.Time:
		w.u8(valTimestamp)
		w.u64(uint64(x.UnixMicro()))
	case Decimal:
		return w.encodeDecimal(x)
	case GeoPoint:
		w.u8(valGeoPoint)
		w.u64(math.Float64bits(x.Lat))
		w.u64(math.Float64bits(x.Lng))
	case []float32:
		w.u8(valVector)
		w.u32(uint32(len(x)))
		for _, item := range x {
			w.u32(math.Float32bits(item))
		}
	default:
		return fmt.Errorf("spyddb: cannot bind a %T", v)
	}
	return nil
}

func (w *binaryWriter) encodeDecimal(d Decimal) error {
	if d.Scale < 0 || d.Scale > maxDecimalScale {
		return fmt.Errorf("spyddb: decimal scale %d out of 0..%d", d.Scale, maxDecimalScale)
	}
	mantissa, ok := new(big.Int).SetString(strings.TrimSpace(d.Mantissa), 10)
	if !ok {
		return fmt.Errorf("spyddb: invalid decimal mantissa %q", d.Mantissa)
	}
	w.u8(valDecimal)
	if err := w.i128(mantissa); err != nil {
		return err
	}
	w.u8(byte(d.Scale))
	return nil
}

func (w *binaryWriter) encodeTagged(v Value, depth int) error {
	switch v.Kind {
	case KindNull:
		w.u8(valNull)
		return nil
	case KindBool:
		b, ok := v.AsBool()
		if !ok {
			return errors.New("spyddb: invalid Bool value")
		}
		return w.encodeValue(b, depth+1)
	case KindU8:
		n, ok := v.AsUint64()
		if !ok || n > math.MaxUint8 {
			return errors.New("spyddb: a U8 does not fit")
		}
		w.u8(valU8)
		w.u8(byte(n))
		return nil
	case KindU16:
		n, ok := v.AsUint64()
		if !ok || n > math.MaxUint16 {
			return errors.New("spyddb: a U16 does not fit")
		}
		w.u8(valU16)
		w.u16(uint16(n))
		return nil
	case KindU32:
		n, ok := v.AsUint64()
		if !ok || n > math.MaxUint32 {
			return errors.New("spyddb: a U32 does not fit")
		}
		w.u8(valU32)
		w.u32(uint32(n))
		return nil
	case KindU64:
		n, ok := v.AsUint64()
		if !ok {
			return errors.New("spyddb: a U64 does not fit")
		}
		w.u8(valU64)
		w.u64(n)
		return nil
	case KindI8:
		n, ok := v.AsInt64()
		if !ok || n < math.MinInt8 || n > math.MaxInt8 {
			return errors.New("spyddb: an I8 does not fit")
		}
		w.u8(valI8)
		w.u8(byte(int8(n)))
		return nil
	case KindI16:
		n, ok := v.AsInt64()
		if !ok || n < math.MinInt16 || n > math.MaxInt16 {
			return errors.New("spyddb: an I16 does not fit")
		}
		w.u8(valI16)
		w.u16(uint16(int16(n)))
		return nil
	case KindI32:
		n, ok := v.AsInt64()
		if !ok || n < math.MinInt32 || n > math.MaxInt32 {
			return errors.New("spyddb: an I32 does not fit")
		}
		w.u8(valI32)
		w.u32(uint32(int32(n)))
		return nil
	case KindI64:
		n, ok := v.AsInt64()
		if !ok {
			return errors.New("spyddb: an I64 does not fit")
		}
		w.u8(valI64)
		w.u64(uint64(n))
		return nil
	case KindF32:
		f, ok := v.AsFloat64()
		if !ok {
			return errors.New("spyddb: invalid F32 value")
		}
		w.u8(valF32)
		w.u32(math.Float32bits(float32(f)))
		return nil
	case KindF64:
		f, ok := v.AsFloat64()
		if !ok {
			return errors.New("spyddb: invalid F64 value")
		}
		w.u8(valF64)
		w.u64(math.Float64bits(f))
		return nil
	case KindString:
		s, _ := v.AsString()
		w.u8(valString)
		return w.str(s)
	case KindText:
		s, _ := v.AsString()
		w.u8(valText)
		return w.str(s)
	case KindBytes:
		b, _ := v.AsBytes()
		w.u8(valBytes)
		return w.bytes(b)
	case KindDecimal:
		d, ok := v.AsDecimal()
		if !ok {
			return errors.New("spyddb: invalid Decimal value")
		}
		return w.encodeDecimal(d)
	case KindTimestamp:
		ts, ok := v.AsTime()
		if !ok {
			return errors.New("spyddb: invalid Timestamp value")
		}
		w.u8(valTimestamp)
		w.u64(uint64(ts.UnixMicro()))
		return nil
	case KindJSON:
		s, ok := v.AsString()
		if !ok {
			raw, err := json.Marshal(v.Raw)
			if err != nil {
				return err
			}
			s = string(raw)
		}
		w.u8(valJson)
		return w.str(s)
	default:
		return fmt.Errorf("spyddb: unsupported binary Value kind %q", v.Kind)
	}
}

func (w *binaryWriter) finishFrame() []byte {
	body := w.buf[HeaderBytes:]
	copy(w.buf[0:4], MagicV2[:])
	binary.BigEndian.PutUint32(w.buf[4:8], uint32(len(body)))
	binary.BigEndian.PutUint32(w.buf[8:12], crc32.Checksum(body, castagnoli))
	return w.buf
}

func (w *binaryWriter) encodeAuthenticate(token string) ([]byte, error) {
	w.reset()
	w.u8(reqAuthenticate)
	if err := w.str(token); err != nil {
		return nil, err
	}
	return w.finishFrame(), nil
}

func (w *binaryWriter) encodeAuthenticatePassword(user, password string) ([]byte, error) {
	w.reset()
	w.u8(reqAuthenticatePassword)
	if err := w.str(user); err != nil {
		return nil, err
	}
	if err := w.str(password); err != nil {
		return nil, err
	}
	return w.finishFrame(), nil
}

func (w *binaryWriter) encodePing() []byte {
	w.reset()
	w.u8(reqPing)
	return w.finishFrame()
}

func (w *binaryWriter) encodeCancel(id uint64) []byte {
	w.reset()
	w.u8(reqCancel)
	w.u64(id)
	return w.finishFrame()
}

func (w *binaryWriter) encodeQuery(id uint64, sql string, params []any) ([]byte, error) {
	w.reset()
	w.u8(reqQuery)
	w.u64(id)
	if err := w.str(sql); err != nil {
		return nil, err
	}
	w.u32(uint32(len(params)))
	for _, p := range params {
		if err := w.encodeValue(p, 0); err != nil {
			return nil, err
		}
	}
	return w.finishFrame(), nil
}

func (w *binaryWriter) encodePrepare(id uint64, sql string) ([]byte, error) {
	w.reset()
	w.u8(reqPrepareStatement)
	w.u64(id)
	if err := w.str(sql); err != nil {
		return nil, err
	}
	return w.finishFrame(), nil
}

func (w *binaryWriter) encodeExecutePrepared(id, stmtID uint64, params []any) ([]byte, error) {
	w.reset()
	w.u8(reqExecutePrepared)
	w.u64(id)
	w.u64(stmtID)
	w.u32(uint32(len(params)))
	for _, p := range params {
		if err := w.encodeValue(p, 0); err != nil {
			return nil, err
		}
	}
	return w.finishFrame(), nil
}

func (w *binaryWriter) encodeClosePrepared(id, stmtID uint64) []byte {
	w.reset()
	w.u8(reqClosePrepared)
	w.u64(id)
	w.u64(stmtID)
	return w.finishFrame()
}

func (w *binaryWriter) encodeUseDatabase(id uint64, db string) ([]byte, error) {
	w.reset()
	w.u8(reqUseDatabase)
	w.u64(id)
	if err := w.str(db); err != nil {
		return nil, err
	}
	return w.finishFrame(), nil
}

func (w *binaryWriter) encodeTxOp(opcode byte, id uint64) []byte {
	w.reset()
	w.u8(opcode)
	w.u64(id)
	return w.finishFrame()
}

// readFrameVersioned reads one SPD1 or SPD2 frame and validates length and CRC32C.
func readFrameVersioned(r *bufio.Reader, max int) (bool, []byte, error) {
	var header [HeaderBytes]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return false, nil, err
	}
	isV2 := header[0] == MagicV2[0] && header[1] == MagicV2[1] && header[2] == MagicV2[2] && header[3] == MagicV2[3]
	isV1 := !isV2 && header[0] == Magic[0] && header[1] == Magic[1] && header[2] == Magic[2] && header[3] == Magic[3]
	if !isV2 && !isV1 {
		return false, nil, errors.New("spyddb: not a SpydWire frame")
	}
	length := int(binary.BigEndian.Uint32(header[4:8]))
	if length > max {
		return false, nil, fmt.Errorf("spyddb: a frame of %d bytes is over the %d limit", length, max)
	}
	want := binary.BigEndian.Uint32(header[8:12])
	body := make([]byte, length)
	if _, err := io.ReadFull(r, body); err != nil {
		return false, nil, err
	}
	if got := crc32.Checksum(body, castagnoli); got != want {
		return false, nil, fmt.Errorf("spyddb: a frame's checksum is %08x and its header says %08x", got, want)
	}
	return isV2, body, nil
}

type binaryReader struct {
	data []byte
	pos  int
}

func (r *binaryReader) remaining() int {
	return len(r.data) - r.pos
}

func (r *binaryReader) take(n int) ([]byte, error) {
	if n < 0 || r.pos+n > len(r.data) {
		return nil, fmt.Errorf("spyddb: truncated SPD2 frame: need %d bytes, have %d", n, r.remaining())
	}
	sl := r.data[r.pos : r.pos+n]
	r.pos += n
	return sl, nil
}

func (r *binaryReader) u8() (byte, error) {
	b, err := r.take(1)
	if err != nil {
		return 0, err
	}
	return b[0], nil
}

func (r *binaryReader) bool() (bool, error) {
	b, err := r.u8()
	if err != nil {
		return false, err
	}
	switch b {
	case 0:
		return false, nil
	case 1:
		return true, nil
	default:
		return false, fmt.Errorf("spyddb: invalid binary boolean byte 0x%02x", b)
	}
}

func (r *binaryReader) u16() (uint16, error) {
	b, err := r.take(2)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint16(b), nil
}

func (r *binaryReader) u32() (uint32, error) {
	b, err := r.take(4)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(b), nil
}

func (r *binaryReader) u64() (uint64, error) {
	b, err := r.take(8)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint64(b), nil
}

func (r *binaryReader) i128() (*big.Int, error) {
	b, err := r.take(16)
	if err != nil {
		return nil, err
	}
	u := new(big.Int).SetBytes(b)
	if b[0]&0x80 != 0 {
		u.Sub(u, two128)
	}
	return u, nil
}

func (r *binaryReader) readCount(minBytes int) (int, error) {
	n, err := r.u32()
	if err != nil {
		return 0, err
	}
	req := uint64(n) * uint64(minBytes)
	if req > uint64(r.remaining()) {
		return 0, fmt.Errorf("spyddb: declared count %d exceeds remaining %d bytes", n, r.remaining())
	}
	return int(n), nil
}

func (r *binaryReader) str() (string, error) {
	n, err := r.readCount(1)
	if err != nil {
		return "", err
	}
	b, err := r.take(n)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func (r *binaryReader) bytes() ([]byte, error) {
	n, err := r.readCount(1)
	if err != nil {
		return nil, err
	}
	b, err := r.take(n)
	if err != nil {
		return nil, err
	}
	out := make([]byte, n)
	copy(out, b)
	return out, nil
}

func (r *binaryReader) readColumns() ([]Column, error) {
	count, err := r.readCount(8)
	if err != nil {
		return nil, err
	}
	cols := make([]Column, count)
	for i := 0; i < count; i++ {
		name, err := r.str()
		if err != nil {
			return nil, err
		}
		dt, err := r.str()
		if err != nil {
			return nil, err
		}
		cols[i] = Column{Name: name, DataType: dt}
	}
	return cols, nil
}

func (r *binaryReader) value(depth int) (Value, error) {
	if depth > maxBinaryDepth {
		return Value{}, fmt.Errorf("spyddb: binary value nesting exceeds depth %d", maxBinaryDepth)
	}
	tag, err := r.u8()
	if err != nil {
		return Value{}, err
	}
	switch tag {
	case valNull:
		return Value{Kind: KindNull}, nil
	case valBool:
		b, err := r.bool()
		if err != nil {
			return Value{}, err
		}
		return Value{Kind: KindBool, Raw: b}, nil
	case valU8:
		v, err := r.u8()
		return Value{Kind: KindU8, Raw: uint64(v)}, err
	case valU16:
		v, err := r.u16()
		return Value{Kind: KindU16, Raw: uint64(v)}, err
	case valU32:
		v, err := r.u32()
		return Value{Kind: KindU32, Raw: uint64(v)}, err
	case valU64:
		v, err := r.u64()
		return Value{Kind: KindU64, Raw: v}, err
	case valI8:
		v, err := r.u8()
		return Value{Kind: KindI8, Raw: int64(int8(v))}, err
	case valI16:
		v, err := r.u16()
		return Value{Kind: KindI16, Raw: int64(int16(v))}, err
	case valI32:
		v, err := r.u32()
		return Value{Kind: KindI32, Raw: int64(int32(v))}, err
	case valI64:
		v, err := r.u64()
		return Value{Kind: KindI64, Raw: int64(v)}, err
	case valF32:
		v, err := r.u32()
		return Value{Kind: KindF32, Raw: float64(math.Float32frombits(v))}, err
	case valF64:
		v, err := r.u64()
		return Value{Kind: KindF64, Raw: math.Float64frombits(v)}, err
	case valDecimal:
		m, err := r.i128()
		if err != nil {
			return Value{}, err
		}
		scale, err := r.u8()
		if err != nil {
			return Value{}, err
		}
		if scale > maxDecimalScale {
			return Value{}, fmt.Errorf("spyddb: decimal scale %d exceeds %d", scale, maxDecimalScale)
		}
		return Value{Kind: KindDecimal, Raw: Decimal{Mantissa: m.String(), Scale: int(scale)}}, nil
	case valString:
		s, err := r.str()
		return Value{Kind: KindString, Raw: s}, err
	case valText:
		s, err := r.str()
		return Value{Kind: KindText, Raw: s}, err
	case valBytes:
		b, err := r.bytes()
		return Value{Kind: KindBytes, Raw: b}, err
	case valTimestamp:
		v, err := r.u64()
		return Value{Kind: KindTimestamp, Raw: int64(v)}, err
	case valDate:
		v, err := r.u32()
		return Value{Kind: KindDate, Raw: int64(int32(v))}, err
	case valUUID:
		b, err := r.take(16)
		if err != nil {
			return Value{}, err
		}
		uuid := fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
			binary.BigEndian.Uint32(b[0:4]),
			binary.BigEndian.Uint16(b[4:6]),
			binary.BigEndian.Uint16(b[6:8]),
			binary.BigEndian.Uint16(b[8:10]),
			b[10:16],
		)
		return Value{Kind: KindUUID, Raw: uuid}, nil
	case valJson, valJsonFallback:
		s, err := r.str()
		return Value{Kind: KindJSON, Raw: s}, err
	case valVector:
		dims, err := r.readCount(4)
		if err != nil {
			return Value{}, err
		}
		vec := make([]any, dims)
		for i := 0; i < dims; i++ {
			bits, err := r.u32()
			if err != nil {
				return Value{}, err
			}
			vec[i] = float64(math.Float32frombits(bits))
		}
		return Value{Kind: KindArray, Raw: vec}, nil
	case valGeoPoint:
		latBits, err := r.u64()
		if err != nil {
			return Value{}, err
		}
		lngBits, err := r.u64()
		if err != nil {
			return Value{}, err
		}
		return Value{
			Kind: "GeoPoint",
			Raw:  GeoPoint{Lat: math.Float64frombits(latBits), Lng: math.Float64frombits(lngBits)},
		}, nil
	case valEnum:
		idx, err := r.u16()
		return Value{Kind: "Enum", Raw: uint64(idx)}, err
	case valArray:
		count, err := r.readCount(1)
		if err != nil {
			return Value{}, err
		}
		items := make([]any, count)
		for i := 0; i < count; i++ {
			v, err := r.value(depth + 1)
			if err != nil {
				return Value{}, err
			}
			items[i] = v
		}
		return Value{Kind: KindArray, Raw: items}, nil
	default:
		return Value{}, fmt.Errorf("spyddb: unknown SPD2 value tag 0x%02x", tag)
	}
}

func decodeReplyV2(body []byte) (reply, error) {
	r := binaryReader{data: body}
	opcode, err := r.u8()
	if err != nil {
		return reply{}, err
	}
	var out reply
	switch opcode {
	case respAuthenticated:
		out.Kind = "authenticated"
		if _, err := r.str(); err != nil {
			return reply{}, err
		}
	case respScramChallenge:
		out.Kind = "scram_challenge"
		if _, err := r.str(); err != nil {
			return reply{}, err
		}
	case respScramAuthenticated:
		out.Kind = "scram_authenticated"
		if _, err := r.str(); err != nil {
			return reply{}, err
		}
		if _, err := r.str(); err != nil {
			return reply{}, err
		}
	case respPong:
		out.Kind = "pong"
	case respCancelled:
		out.Kind = "cancelled"
		id, err := r.u64()
		if err != nil {
			return reply{}, err
		}
		found, err := r.bool()
		if err != nil {
			return reply{}, err
		}
		out.ID = id
		out.Found = found
	case respError:
		out.Kind = "error"
		hasID, err := r.bool()
		if err != nil {
			return reply{}, err
		}
		if hasID {
			id, err := r.u64()
			if err != nil {
				return reply{}, err
			}
			out.ID = id
		}
		code, err := r.str()
		if err != nil {
			return reply{}, err
		}
		msg, err := r.str()
		if err != nil {
			return reply{}, err
		}
		out.Code = code
		out.Message = msg
	case respResult:
		out.Kind = "result"
		id, err := r.u64()
		if err != nil {
			return reply{}, err
		}
		affected, err := r.u64()
		if err != nil {
			return reply{}, err
		}
		hasMsg, err := r.bool()
		if err != nil {
			return reply{}, err
		}
		var msg string
		if hasMsg {
			msg, err = r.str()
			if err != nil {
				return reply{}, err
			}
		}
		cols, err := r.readColumns()
		if err != nil {
			return reply{}, err
		}
		rowCount, err := r.readCount(4)
		if err != nil {
			return reply{}, err
		}
		rows := make([][]Value, rowCount)
		for i := 0; i < rowCount; i++ {
			cellCount, err := r.readCount(1)
			if err != nil {
				return reply{}, err
			}
			row := make([]Value, cellCount)
			for c := 0; c < cellCount; c++ {
				row[c], err = r.value(0)
				if err != nil {
					return reply{}, err
				}
			}
			rows[i] = row
		}
		out.ID = id
		out.Affected = affected
		out.Message = msg
		out.Result = msg
		out.Columns = cols
		out.Rows = rows
	case respStatementPrepared:
		out.Kind = "statement_prepared"
		id, err := r.u64()
		if err != nil {
			return reply{}, err
		}
		stmtID, err := r.u64()
		if err != nil {
			return reply{}, err
		}
		readOnly, err := r.bool()
		if err != nil {
			return reply{}, err
		}
		cols, err := r.readColumns()
		if err != nil {
			return reply{}, err
		}
		out.ID = id
		out.StatementID = stmtID
		out.ReadOnly = readOnly
		out.Columns = cols
	case respStatementClosed:
		out.Kind = "statement_closed"
		id, err := r.u64()
		if err != nil {
			return reply{}, err
		}
		closed, err := r.bool()
		if err != nil {
			return reply{}, err
		}
		out.ID = id
		out.Closed = closed
	case respDatabaseSelected:
		out.Kind = "database_selected"
		id, err := r.u64()
		if err != nil {
			return reply{}, err
		}
		db, err := r.str()
		if err != nil {
			return reply{}, err
		}
		out.ID = id
		out.Database = db
	case respTransactionState:
		out.Kind = "transaction_state"
		id, err := r.u64()
		if err != nil {
			return reply{}, err
		}
		stateByte, err := r.u8()
		if err != nil {
			return reply{}, err
		}
		out.ID = id
		switch stateByte {
		case 1:
			out.TxState = "begun"
		case 2:
			out.TxState = "committed"
		case 3:
			out.TxState = "rolled_back"
		default:
			return reply{}, fmt.Errorf("spyddb: unknown binary tx state %d", stateByte)
		}
	case respPrepared2PC:
		out.Kind = "prepared"
		out.ID, err = r.u64()
		if err != nil {
			return reply{}, err
		}
	case respDecided2PC:
		out.Kind = "decided"
		out.ID, err = r.u64()
		if err != nil {
			return reply{}, err
		}
	case respApplied2PC:
		out.Kind = "applied"
		out.ID, err = r.u64()
		if err != nil {
			return reply{}, err
		}
	default:
		return reply{}, fmt.Errorf("spyddb: unknown SPD2 response opcode 0x%02x", opcode)
	}
	if r.remaining() != 0 {
		return reply{}, fmt.Errorf("spyddb: %d trailing unexpected bytes at end of SPD2 frame", r.remaining())
	}
	return out, nil
}
