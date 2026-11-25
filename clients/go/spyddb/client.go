// Package spyddb is the official Go driver for SpydDB.
//
// It speaks the SpydWire frame protocol directly: a 12-byte header of magic,
// body length and CRC32C, then a JSON body. There is no C library and no
// cgo, so the driver is a single package with no build tags.
//
//	client, err := spyddb.Open("spyddb://bench:token@127.0.0.1:5433/bench")
//	if err != nil {
//	    return err
//	}
//	defer client.Close()
//
//	rows, err := client.Query(ctx, "users | where age > $1", 30)
//	for _, row := range rows {
//	    fmt.Println(row[0].AsInt64())
//	}
//
// A query's values come back as [Value], a tagged union that keeps the type the
// engine reported. Use the As* methods to read one as a Go value; they report
// whether the value is of that type rather than silently converting, because a
// `u64` above 2^53 read as an `int` is wrong in a way that is hard to see.
package spyddb

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Magic identifies a SpydWire frame.
var Magic = [4]byte{'S', 'P', 'D', '1'}

// HeaderBytes is the size of a frame header.
const HeaderBytes = 12

// DefaultMaxFrameBytes is the largest frame body the driver accepts unless
// Options overrides it. It matches the server's default, so a frame that the
// driver refuses is one the server would have refused to send.
const DefaultMaxFrameBytes = 8 * 1024 * 1024

// DefaultPort is the port a connection string omits.
const DefaultPort = 5433

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// ------------------------------------------------------------------- values

// Kind is the tag of a Value.
type Kind string

// The kinds a Value can carry, as the engine names them.
const (
	KindNull      Kind = "Null"
	KindBool      Kind = "Bool"
	KindU8        Kind = "U8"
	KindU16       Kind = "U16"
	KindU32       Kind = "U32"
	KindU64       Kind = "U64"
	KindI8        Kind = "I8"
	KindI16       Kind = "I16"
	KindI32       Kind = "I32"
	KindI64       Kind = "I64"
	KindF32       Kind = "F32"
	KindF64       Kind = "F64"
	KindDecimal   Kind = "Decimal"
	KindString    Kind = "String"
	KindText      Kind = "Text"
	KindBytes     Kind = "Bytes"
	KindTimestamp Kind = "Timestamp"
	KindDate      Kind = "Date"
	KindUUID      Kind = "UUID"
	KindJSON      Kind = "Json"
	KindArray     Kind = "Array"
	KindVector    Kind = "Vector"
	KindGeoPoint  Kind = "GeoPoint"
	KindEnum      Kind = "Enum"
)

// Decimal is a fixed-precision number: Mantissa * 10^-Scale.
//
// It is kept as its parts rather than a float because 0.1 is not a float, and a
// driver that turned a decimal into one would change a money value.
type Decimal struct {
	Mantissa string
	Scale    int
}

// String renders the decimal in its ordinary form.
func (d Decimal) String() string {
	negative := strings.HasPrefix(d.Mantissa, "-")
	digits := strings.TrimPrefix(d.Mantissa, "-")
	for len(digits) <= d.Scale {
		digits = "0" + digits
	}
	if d.Scale == 0 {
		if negative {
			return "-" + digits
		}
		return digits
	}
	split := len(digits) - d.Scale
	out := digits[:split] + "." + digits[split:]
	if negative {
		return "-" + out
	}
	return out
}

// Value is one cell of a result, keeping the type the engine reported.
type Value struct {
	Kind Kind
	// Raw is the decoder's intermediate form: bool, float64, string, []any,
	// or a map for the structured kinds.
	Raw any
}

// Null reports whether the value is SQL NULL.
func (v Value) Null() bool { return v.Kind == KindNull }

// AsBool reads the value as a bool.
func (v Value) AsBool() (bool, bool) {
	b, ok := v.Raw.(bool)
	return b, ok && v.Kind == KindBool
}

// AsInt64 reads the value as an int64. It accepts the signed and unsigned
// integer kinds and reports false when the value does not fit, which a `u64`
// above MaxInt64 does not.
func (v Value) AsInt64() (int64, bool) {
	switch v.Kind {
	case KindI8, KindI16, KindI32, KindI64:
		switch n := v.Raw.(type) {
		case int64:
			return n, true
		case int32:
			return int64(n), true
		case int16:
			return int64(n), true
		case int8:
			return int64(n), true
		case float64:
			return int64(n), n == float64(int64(n))
		case json.Number:
			i, err := n.Int64()
			return i, err == nil
		case string:
			i, err := strconv.ParseInt(n, 10, 64)
			return i, err == nil
		}
	case KindU8, KindU16, KindU32, KindU64:
		switch n := v.Raw.(type) {
		case uint64:
			if n > math.MaxInt64 {
				return 0, false
			}
			return int64(n), true
		case uint32:
			return int64(n), true
		case uint16:
			return int64(n), true
		case uint8:
			return int64(n), true
		case float64:
			if n < 0 || n > float64(1<<63-1) {
				return 0, false
			}
			return int64(n), n == float64(int64(n))
		case json.Number:
			i, err := n.Int64()
			return i, err == nil
		case string:
			i, err := strconv.ParseInt(n, 10, 64)
			return i, err == nil
		}
	}
	return 0, false
}

// AsUint64 reads the value as a uint64, which is the only way to read a `u64`
// that is above MaxInt64 without losing it.
func (v Value) AsUint64() (uint64, bool) {
	switch v.Kind {
	case KindU8, KindU16, KindU32, KindU64:
		switch n := v.Raw.(type) {
		case uint64:
			return n, true
		case uint32:
			return uint64(n), true
		case uint16:
			return uint64(n), true
		case uint8:
			return uint64(n), true
		case float64:
			if n < 0 {
				return 0, false
			}
			return uint64(n), n == float64(uint64(n))
		case json.Number:
			i, err := strconv.ParseUint(n.String(), 10, 64)
			return i, err == nil
		case string:
			i, err := strconv.ParseUint(n, 10, 64)
			return i, err == nil
		}
	case KindI8, KindI16, KindI32, KindI64:
		switch n := v.Raw.(type) {
		case int64:
			if n < 0 {
				return 0, false
			}
			return uint64(n), true
		case float64:
			if n < 0 {
				return 0, false
			}
			return uint64(n), n == float64(uint64(n))
		}
	}
	return 0, false
}

// AsFloat64 reads the value as a float64.
func (v Value) AsFloat64() (float64, bool) {
	switch n := v.Raw.(type) {
	case float64:
		switch v.Kind {
		case KindF32, KindF64, KindI8, KindI16, KindI32, KindI64,
			KindU8, KindU16, KindU32, KindU64:
			return n, true
		}
	case int64:
		switch v.Kind {
		case KindI8, KindI16, KindI32, KindI64, KindU8, KindU16, KindU32, KindU64:
			return float64(n), true
		}
	case uint64:
		switch v.Kind {
		case KindU8, KindU16, KindU32, KindU64:
			return float64(n), true
		}
	case json.Number:
		f, err := n.Float64()
		return f, err == nil && (v.Kind == KindF32 || v.Kind == KindF64)
	}
	return 0, false
}

// AsString reads the value as a string, for the text kinds.
func (v Value) AsString() (string, bool) {
	s, ok := v.Raw.(string)
	switch v.Kind {
	case KindString, KindText, KindUUID, KindDate, KindTimestamp, KindJSON:
		return s, ok
	}
	return "", false
}

// AsBytes reads a `Bytes` value. The wire carries it base64, which the decoder
// has already undone.
func (v Value) AsBytes() ([]byte, bool) {
	b, ok := v.Raw.([]byte)
	return b, ok && v.Kind == KindBytes
}

// AsDecimal reads a decimal without losing precision.
func (v Value) AsDecimal() (Decimal, bool) {
	if v.Kind != KindDecimal {
		return Decimal{}, false
	}
	if d, ok := v.Raw.(Decimal); ok {
		return d, true
	}
	m, ok := v.Raw.(map[string]any)
	if !ok {
		return Decimal{}, false
	}
	mantissa, hasMantissa := m["mantissa"]
	scale, hasScale := m["scale"]
	if !hasMantissa || !hasScale {
		return Decimal{}, false
	}
	sc, ok := scale.(float64)
	if !ok {
		return Decimal{}, false
	}
	switch n := mantissa.(type) {
	case string:
		return Decimal{Mantissa: n, Scale: int(sc)}, true
	case json.Number:
		return Decimal{Mantissa: n.String(), Scale: int(sc)}, true
	case float64:
		return Decimal{Mantissa: strconv.FormatInt(int64(n), 10), Scale: int(sc)}, true
	}
	return Decimal{}, false
}

// AsTime reads a `Timestamp` as a time in UTC, from microseconds since the
// epoch.
func (v Value) AsTime() (time.Time, bool) {
	if v.Kind != KindTimestamp {
		return time.Time{}, false
	}
	switch n := v.Raw.(type) {
	case time.Time:
		return n.UTC(), true
	case int64:
		return time.UnixMicro(n).UTC(), true
	case float64:
		return time.UnixMicro(int64(n)).UTC(), true
	case json.Number:
		i, err := n.Int64()
		if err != nil {
			return time.Time{}, false
		}
		return time.UnixMicro(i).UTC(), true
	case string:
		i, err := strconv.ParseInt(n, 10, 64)
		if err != nil {
			return time.Time{}, false
		}
		return time.UnixMicro(i).UTC(), true
	}
	return time.Time{}, false
}

// AsArray reads an array value.
func (v Value) AsArray() ([]any, bool) {
	a, ok := v.Raw.([]any)
	return a, ok && v.Kind == KindArray
}

// decodeValue turns the wire's one-key object into a Value.
func decodeValue(raw json.RawMessage) (Value, error) {
	if string(raw) == `"Null"` {
		return Value{Kind: KindNull}, nil
	}
	var tagged map[string]json.RawMessage
	if err := json.Unmarshal(raw, &tagged); err != nil {
		return Value{}, fmt.Errorf("spyddb: not a value: %w", err)
	}
	if len(tagged) != 1 {
		return Value{}, fmt.Errorf("spyddb: not a value: %s", raw)
	}
	for tag, payload := range tagged {
		kind := Kind(tag)
		v := Value{Kind: kind}
		switch kind {
		case KindBool:
			var b bool
			if err := json.Unmarshal(payload, &b); err != nil {
				return Value{}, err
			}
			v.Raw = b
		case KindU8, KindU16, KindU32, KindU64, KindI8, KindI16, KindI32, KindI64:
			// An integer is a JSON number; the decoder keeps it as a
			// json.Number so a u64 above 2^53 is not rounded through float64.
			dec := json.NewDecoder(strings.NewReader(string(payload)))
			dec.UseNumber()
			var n any
			if err := dec.Decode(&n); err != nil {
				return Value{}, err
			}
			v.Raw = n
		case KindF32, KindF64:
			var f float64
			if err := json.Unmarshal(payload, &f); err != nil {
				return Value{}, err
			}
			v.Raw = f
		case KindString, KindText:
			var s string
			if err := json.Unmarshal(payload, &s); err != nil {
				return Value{}, err
			}
			v.Raw = s
		case KindUUID:
			var s string
			if err := json.Unmarshal(payload, &s); err != nil {
				return Value{}, err
			}
			v.Raw = s
		case KindBytes:
			var s string
			if err := json.Unmarshal(payload, &s); err != nil {
				return Value{}, err
			}
			b, err := base64.StdEncoding.DecodeString(s)
			if err != nil {
				return Value{}, fmt.Errorf("spyddb: a Bytes value is not base64: %w", err)
			}
			v.Raw = b
		case KindTimestamp, KindDate:
			dec := json.NewDecoder(strings.NewReader(string(payload)))
			dec.UseNumber()
			var n any
			if err := dec.Decode(&n); err != nil {
				return Value{}, err
			}
			v.Raw = n
		case KindDecimal:
			var m map[string]any
			if err := json.Unmarshal(payload, &m); err != nil {
				return Value{}, err
			}
			v.Raw = m
		case KindJSON:
			// A JSON value is passed through as its text, because the engine
			// sends it as one and re-encoding it would change key order.
			v.Raw = string(payload)
			if strings.HasPrefix(v.Raw.(string), `"`) {
				var s string
				if err := json.Unmarshal(payload, &s); err == nil {
					v.Raw = s
				}
			}
		case KindArray:
			var items []json.RawMessage
			if err := json.Unmarshal(payload, &items); err != nil {
				return Value{}, err
			}
			decoded := make([]any, 0, len(items))
			for _, item := range items {
				inner, err := decodeValue(item)
				if err != nil {
					return Value{}, err
				}
				decoded = append(decoded, inner)
			}
			v.Raw = decoded
		default:
			// An unknown kind is kept as its raw text rather than refused: a
			// server that grows a type must not break an old driver.
			v.Raw = string(payload)
		}
		return v, nil
	}
	return Value{Kind: KindNull}, nil
}

// encodeValue turns a Go value into the wire's tagged form.
//
// It is the inverse of decodeValue for the types a caller binds: a parameter is
// usually a number, a string, a bool, a time or nil.
func encodeValue(v any) (json.RawMessage, error) {
	switch x := v.(type) {
	case nil:
		return json.RawMessage(`"Null"`), nil
	case Value:
		return encodeTagged(x)
	case bool:
		return json.Marshal(map[string]any{"Bool": x})
	case int:
		return json.Marshal(map[string]any{"I64": x})
	case int8:
		return json.Marshal(map[string]any{"I8": x})
	case int16:
		return json.Marshal(map[string]any{"I16": x})
	case int32:
		return json.Marshal(map[string]any{"I32": x})
	case int64:
		return json.Marshal(map[string]any{"I64": x})
	case uint:
		return json.Marshal(map[string]any{"U64": x})
	case uint8:
		return json.Marshal(map[string]any{"U8": x})
	case uint16:
		return json.Marshal(map[string]any{"U16": x})
	case uint32:
		return json.Marshal(map[string]any{"U32": x})
	case uint64:
		return json.Marshal(map[string]any{"U64": x})
	case float32:
		return json.Marshal(map[string]any{"F32": x})
	case float64:
		return json.Marshal(map[string]any{"F64": x})
	case string:
		return json.Marshal(map[string]any{"Text": x})
	case []byte:
		return json.Marshal(map[string]any{"Bytes": base64.StdEncoding.EncodeToString(x)})
	case time.Time:
		return json.Marshal(map[string]any{"Timestamp": x.UnixMicro()})
	case Decimal:
		return json.Marshal(map[string]any{
			"Decimal": map[string]any{"mantissa": x.Mantissa, "scale": x.Scale},
		})
	default:
		return nil, fmt.Errorf("spyddb: cannot bind a %T", v)
	}
}

// encodeTagged re-encodes a Value, for a caller that binds one it read.
func encodeTagged(v Value) (json.RawMessage, error) {
	switch v.Kind {
	case KindNull:
		return json.RawMessage(`"Null"`), nil
	case KindBool:
		b, _ := v.AsBool()
		return json.Marshal(map[string]any{"Bool": b})
	case KindU64, KindU32, KindU16, KindU8:
		n, ok := v.AsUint64()
		if !ok {
			return nil, errors.New("spyddb: a " + string(v.Kind) + " does not fit")
		}
		return json.Marshal(map[string]any{string(v.Kind): n})
	case KindI64, KindI32, KindI16, KindI8:
		n, ok := v.AsInt64()
		if !ok {
			return nil, errors.New("spyddb: a " + string(v.Kind) + " does not fit")
		}
		return json.Marshal(map[string]any{string(v.Kind): n})
	case KindF64, KindF32:
		f, _ := v.AsFloat64()
		return json.Marshal(map[string]any{string(v.Kind): f})
	case KindString, KindText, KindUUID:
		s, _ := v.AsString()
		return json.Marshal(map[string]any{string(v.Kind): s})
	case KindBytes:
		b, _ := v.AsBytes()
		return json.Marshal(map[string]any{"Bytes": base64.StdEncoding.EncodeToString(b)})
	default:
		return json.Marshal(map[string]any{string(v.Kind): v.Raw})
	}
}

// --------------------------------------------------------------------- frames

// writeFrame writes one frame.
func writeFrame(w io.Writer, body []byte) error {
	header := make([]byte, HeaderBytes)
	copy(header[0:4], Magic[:])
	header[4] = byte(len(body) >> 24)
	header[5] = byte(len(body) >> 16)
	header[6] = byte(len(body) >> 8)
	header[7] = byte(len(body))
	sum := crc32.Checksum(body, castagnoli)
	header[8] = byte(sum >> 24)
	header[9] = byte(sum >> 16)
	header[10] = byte(sum >> 8)
	header[11] = byte(sum)
	if _, err := w.Write(header); err != nil {
		return err
	}
	_, err := w.Write(body)
	return err
}

// readFrame reads one frame and checks its magic, length and checksum.
func readFrame(r *bufio.Reader, max int) ([]byte, error) {
	header := make([]byte, HeaderBytes)
	if _, err := io.ReadFull(r, header); err != nil {
		return nil, err
	}
	if header[0] != Magic[0] || header[1] != Magic[1] || header[2] != Magic[2] || header[3] != Magic[3] {
		return nil, errors.New("spyddb: not a SpydWire frame")
	}
	length := int(uint32(header[4])<<24 | uint32(header[5])<<16 | uint32(header[6])<<8 | uint32(header[7]))
	if length > max {
		return nil, fmt.Errorf("spyddb: a frame of %d bytes is over the %d limit", length, max)
	}
	want := uint32(header[8])<<24 | uint32(header[9])<<16 | uint32(header[10])<<8 | uint32(header[11])
	body := make([]byte, length)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, err
	}
	if got := crc32.Checksum(body, castagnoli); got != want {
		return nil, fmt.Errorf("spyddb: a frame's checksum is %08x and its header says %08x", got, want)
	}
	return body, nil
}

// ---------------------------------------------------------------- connection

// Options is what a connection string resolves to, and what WithOptions takes.
type Options struct {
	Host     string
	Port     int
	User     string
	Password string
	Database string
	// TLS, when set, wraps the connection. The driver does not verify a
	// certificate by default only when InsecureSkipVerify is set explicitly.
	TLS *tls.Config
	// Timeout bounds dialing and each read and write. Zero means no limit.
	Timeout time.Duration
	// MaxFrameBytes bounds a frame's body.
	MaxFrameBytes int
}

// parseConnectionString reads `spyddb://user:password@host:port/database?tls=true&ca=...&server_name=...`
// or `spydwire://...`.
func parseConnectionString(dsn string) (Options, error) {
	options := Options{Host: "127.0.0.1", Port: DefaultPort, MaxFrameBytes: DefaultMaxFrameBytes}
	trimmed := strings.TrimPrefix(strings.TrimPrefix(dsn, "spyddb://"), "spydwire://")
	parsed, err := url.Parse("spyddb://" + trimmed)
	if err != nil {
		return options, fmt.Errorf("spyddb: %q is not a connection string: %w", dsn, err)
	}
	if parsed.Hostname() != "" {
		options.Host = parsed.Hostname()
	}
	if port := parsed.Port(); port != "" {
		p, err := strconv.Atoi(port)
		if err != nil {
			return options, fmt.Errorf("spyddb: %q is not a port", port)
		}
		options.Port = p
	}
	if parsed.User != nil {
		options.User = parsed.User.Username()
		options.Password, _ = parsed.User.Password()
	}
	if parsed.Path != "" && parsed.Path != "/" {
		options.Database = strings.TrimPrefix(parsed.Path, "/")
	}
	query := parsed.Query()
	useTLS := false
	tlsExplicitFalse := false
	if rawTLS := query.Get("tls"); rawTLS != "" {
		switch strings.ToLower(rawTLS) {
		case "true", "1", "yes":
			useTLS = true
		case "false", "0", "no":
			tlsExplicitFalse = true
		default:
			return options, fmt.Errorf("spyddb: invalid tls query value %q", rawTLS)
		}
	}
	caPath := query.Get("ca")
	if caPath == "" {
		caPath = query.Get("ca_cert")
	}
	serverName := query.Get("server_name")
	if caPath != "" || serverName != "" {
		if tlsExplicitFalse {
			return options, errors.New("spyddb: cannot set ca or server_name when tls=false")
		}
		if caPath != "" {
			useTLS = true
		}
	}
	if useTLS {
		if serverName == "" {
			serverName = options.Host
		}
		cfg := &tls.Config{
			MinVersion: tls.VersionTLS12,
			ServerName: serverName,
		}
		if caPath != "" {
			pemBytes, err := os.ReadFile(caPath)
			if err != nil {
				return options, fmt.Errorf("spyddb: cannot read CA certificate %q: %w", caPath, err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pemBytes) {
				return options, fmt.Errorf("spyddb: no PEM certificates found in %q", caPath)
			}
			cfg.RootCAs = pool
		}
		options.TLS = cfg
	}
	return options, nil
}

// PreparedStatement identifies a server-side cached prepared statement.
type PreparedStatement struct {
	ID       uint64
	ReadOnly bool
	Columns  []Column
	SQL      string
}

// Client is one authenticated connection.
//
// It is safe for one goroutine at a time; use Pool for concurrent work.
type Client struct {
	conn     net.Conn
	reader   *bufio.Reader
	writer   binaryWriter
	options  Options
	nextID   atomic.Uint64
	mu       sync.Mutex
	closed   bool
	lastUsed time.Time
}

// Open connects with a connection string.
func Open(dsn string) (*Client, error) {
	options, err := parseConnectionString(dsn)
	if err != nil {
		return nil, err
	}
	return OpenWithOptions(options)
}

// OpenWithOptions connects with explicit options.
func OpenWithOptions(options Options) (*Client, error) {
	if options.Host == "" {
		options.Host = "127.0.0.1"
	}
	if options.Port == 0 {
		options.Port = DefaultPort
	}
	if options.MaxFrameBytes == 0 {
		options.MaxFrameBytes = DefaultMaxFrameBytes
	}
	address := net.JoinHostPort(options.Host, strconv.Itoa(options.Port))
	dialer := net.Dialer{Timeout: options.Timeout}
	conn, err := dialer.Dial("tcp", address)
	if err != nil {
		return nil, fmt.Errorf("spyddb: cannot reach %s: %w", address, err)
	}
	if tcpConn, ok := conn.(*net.TCPConn); ok {
		_ = tcpConn.SetNoDelay(true)
	}
	if options.TLS != nil {
		tlsConn := tls.Client(conn, options.TLS)
		if err := tlsConn.Handshake(); err != nil {
			conn.Close()
			return nil, fmt.Errorf("spyddb: TLS with %s: %w", address, err)
		}
		conn = tlsConn
	}
	client := &Client{
		conn:    conn,
		reader:  bufio.NewReaderSize(conn, 64*1024),
		writer:  newBinaryWriter(512),
		options: options,
	}
	if err := client.authenticate(); err != nil {
		conn.Close()
		return nil, err
	}
	client.lastUsed = time.Now()
	return client, nil
}

// authenticate proves the configured credential.
func (c *Client) authenticate() error {
	var frame []byte
	var err error
	if c.options.User != "" && c.options.Password != "" {
		frame, err = c.writer.encodeAuthenticatePassword(c.options.User, c.options.Password)
	} else if c.options.Password != "" {
		frame, err = c.writer.encodeAuthenticate(c.options.Password)
	} else {
		return errors.New("spyddb: a connection needs a token or a user and password")
	}
	if err != nil {
		return err
	}
	response, err := c.exchangeBinaryFrame(frame)
	if err != nil {
		return err
	}
	switch response.Kind {
	case "authenticated", "scram_authenticated":
		return nil
	case "error":
		return &Error{Code: response.Code, Message: response.Message}
	default:
		return fmt.Errorf("spyddb: authentication answered %q", response.Kind)
	}
}

// reply is the part of a response every message shares.
type reply struct {
	Kind        string
	Code        string
	Message     string
	ID          uint64
	Columns     []Column
	Rows        [][]Value
	Affected    uint64
	Result      string
	Found       bool
	StatementID uint64
	ReadOnly    bool
	Closed      bool
	Database    string
	TxState     string
}

// Column describes one column of a result.
type Column struct {
	Name     string
	DataType string
}

// exchangeBinaryFrame sends a pre-built SPD2 frame and decodes either SPD2 or SPD1 response.
func (c *Client) exchangeBinaryFrame(frame []byte) (reply, error) {
	if c.options.Timeout > 0 {
		deadline := time.Now().Add(c.options.Timeout)
		if err := c.conn.SetDeadline(deadline); err != nil {
			return reply{}, err
		}
	}
	if _, err := c.conn.Write(frame); err != nil {
		return reply{}, fmt.Errorf("spyddb: cannot send: %w", err)
	}
	isBinary, body, err := readFrameVersioned(c.reader, c.options.MaxFrameBytes)
	if err != nil {
		return reply{}, fmt.Errorf("spyddb: cannot read: %w", err)
	}
	if isBinary {
		return decodeReplyV2(body)
	}
	return decodeReply(body)
}

// decodeReply reads the response envelope.
func decodeReply(frame []byte) (reply, error) {
	var envelope struct {
		Type     string            `json:"type"`
		Message  *string           `json:"message"`
		ID       *uint64           `json:"id"`
		Affected *uint64           `json:"affected"`
		Found    *bool             `json:"found"`
		Columns  []struct {
			Name     string `json:"name"`
			DataType string `json:"data_type"`
		} `json:"columns"`
		Rows [][]json.RawMessage `json:"rows"`
	}
	if err := json.Unmarshal(frame, &envelope); err != nil {
		return reply{}, fmt.Errorf("spyddb: a response is not JSON: %w", err)
	}
	out := reply{Kind: envelope.Type}
	if envelope.Message != nil {
		out.Message = *envelope.Message
	}
	if envelope.ID != nil {
		out.ID = *envelope.ID
	}
	if envelope.Affected != nil {
		out.Affected = *envelope.Affected
	}
	if envelope.Found != nil {
		out.Found = *envelope.Found
	}
	for _, column := range envelope.Columns {
		out.Columns = append(out.Columns, Column{Name: column.Name, DataType: column.DataType})
	}
	// The message of a successful statement is in `message` too, so a caller
	// can tell "created 3 rows" from an error's text by the type.
	out.Result = out.Message
	for _, raw := range envelope.Rows {
		row := make([]Value, 0, len(raw))
		for _, cell := range raw {
			value, err := decodeValue(cell)
			if err != nil {
				return reply{}, err
			}
			row = append(row, value)
		}
		out.Rows = append(out.Rows, row)
	}
	return out, nil
}

// Error is a statement or authentication failure reported by the server.
type Error struct {
	Code    string
	Message string
}

func (e *Error) Error() string { return "spyddb: " + e.Message }

// Query runs a statement and answers its rows.
func (c *Client) Query(ctx context.Context, sql string, parameters ...any) ([]Row, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, errors.New("spyddb: the connection is closed")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	frame, err := c.writer.encodeQuery(c.nextID.Add(1), sql, parameters)
	if err != nil {
		return nil, err
	}
	response, err := c.exchangeBinaryFrame(frame)
	if err != nil {
		return nil, err
	}
	c.lastUsed = time.Now()
	if response.Kind == "error" {
		return nil, &Error{Code: response.Code, Message: response.Message}
	}
	rows := make([]Row, 0, len(response.Rows))
	for _, cells := range response.Rows {
		rows = append(rows, Row{Columns: response.Columns, Values: cells})
	}
	return rows, nil
}

// Exec runs a statement and answers how many rows it changed.
func (c *Client) Exec(ctx context.Context, sql string, parameters ...any) (uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return 0, errors.New("spyddb: the connection is closed")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	frame, err := c.writer.encodeQuery(c.nextID.Add(1), sql, parameters)
	if err != nil {
		return 0, err
	}
	response, err := c.exchangeBinaryFrame(frame)
	if err != nil {
		return 0, err
	}
	c.lastUsed = time.Now()
	if response.Kind == "error" {
		return 0, &Error{Code: response.Code, Message: response.Message}
	}
	return response.Affected, nil
}

// Prepare analyzes and caches a statement on the server.
func (c *Client) Prepare(ctx context.Context, sql string) (*PreparedStatement, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, errors.New("spyddb: the connection is closed")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	frame, err := c.writer.encodePrepare(c.nextID.Add(1), sql)
	if err != nil {
		return nil, err
	}
	response, err := c.exchangeBinaryFrame(frame)
	if err != nil {
		return nil, err
	}
	c.lastUsed = time.Now()
	if response.Kind == "error" {
		return nil, &Error{Code: response.Code, Message: response.Message}
	}
	if response.Kind != "statement_prepared" {
		return nil, fmt.Errorf("spyddb: prepare answered %q", response.Kind)
	}
	return &PreparedStatement{
		ID:       response.StatementID,
		ReadOnly: response.ReadOnly,
		Columns:  response.Columns,
		SQL:      sql,
	}, nil
}

// QueryPrepared executes a prepared statement and returns its rows.
func (c *Client) QueryPrepared(ctx context.Context, stmt *PreparedStatement, parameters ...any) ([]Row, error) {
	if stmt == nil {
		return nil, errors.New("spyddb: prepared statement cannot be nil")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, errors.New("spyddb: the connection is closed")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	frame, err := c.writer.encodeExecutePrepared(c.nextID.Add(1), stmt.ID, parameters)
	if err != nil {
		return nil, err
	}
	response, err := c.exchangeBinaryFrame(frame)
	if err != nil {
		return nil, err
	}
	c.lastUsed = time.Now()
	if response.Kind == "error" {
		return nil, &Error{Code: response.Code, Message: response.Message}
	}
	rows := make([]Row, 0, len(response.Rows))
	for _, cells := range response.Rows {
		rows = append(rows, Row{Columns: response.Columns, Values: cells})
	}
	return rows, nil
}

// ExecPrepared executes a prepared statement and returns its affected row count.
func (c *Client) ExecPrepared(ctx context.Context, stmt *PreparedStatement, parameters ...any) (uint64, error) {
	if stmt == nil {
		return 0, errors.New("spyddb: prepared statement cannot be nil")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return 0, errors.New("spyddb: the connection is closed")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	frame, err := c.writer.encodeExecutePrepared(c.nextID.Add(1), stmt.ID, parameters)
	if err != nil {
		return 0, err
	}
	response, err := c.exchangeBinaryFrame(frame)
	if err != nil {
		return 0, err
	}
	c.lastUsed = time.Now()
	if response.Kind == "error" {
		return 0, &Error{Code: response.Code, Message: response.Message}
	}
	return response.Affected, nil
}

// ClosePrepared releases a prepared statement on the server.
func (c *Client) ClosePrepared(ctx context.Context, stmt *PreparedStatement) (bool, error) {
	if stmt == nil {
		return false, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false, errors.New("spyddb: the connection is closed")
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	frame := c.writer.encodeClosePrepared(c.nextID.Add(1), stmt.ID)
	response, err := c.exchangeBinaryFrame(frame)
	if err != nil {
		return false, err
	}
	c.lastUsed = time.Now()
	if response.Kind == "error" {
		return false, &Error{Code: response.Code, Message: response.Message}
	}
	return response.Closed, nil
}

// UseDatabase selects the active database on this connection.
func (c *Client) UseDatabase(ctx context.Context, database string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return "", errors.New("spyddb: the connection is closed")
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	frame, err := c.writer.encodeUseDatabase(c.nextID.Add(1), database)
	if err != nil {
		return "", err
	}
	response, err := c.exchangeBinaryFrame(frame)
	if err != nil {
		return "", err
	}
	c.lastUsed = time.Now()
	if response.Kind == "error" {
		return "", &Error{Code: response.Code, Message: response.Message}
	}
	return response.Database, nil
}

// Begin starts an interactive transaction on this connection.
func (c *Client) Begin(ctx context.Context) error {
	return c.txOp(ctx, reqBeginTransaction, "begun")
}

// Commit commits the active transaction on this connection.
func (c *Client) Commit(ctx context.Context) error {
	return c.txOp(ctx, reqCommitTransaction, "committed")
}

// Rollback rolls back the active transaction on this connection.
func (c *Client) Rollback(ctx context.Context) error {
	return c.txOp(ctx, reqRollbackTransaction, "rolled_back")
}

func (c *Client) txOp(ctx context.Context, opcode byte, expectedState string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errors.New("spyddb: the connection is closed")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	frame := c.writer.encodeTxOp(opcode, c.nextID.Add(1))
	response, err := c.exchangeBinaryFrame(frame)
	if err != nil {
		return err
	}
	c.lastUsed = time.Now()
	if response.Kind == "error" {
		return &Error{Code: response.Code, Message: response.Message}
	}
	if response.Kind != "transaction_state" || response.TxState != expectedState {
		return fmt.Errorf("spyddb: unexpected tx response %q (%q)", response.Kind, response.TxState)
	}
	return nil
}

// Ping checks that the server is alive without running SQL.
func (c *Client) Ping(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errors.New("spyddb: the connection is closed")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	response, err := c.exchangeBinaryFrame(c.writer.encodePing())
	if err != nil {
		return err
	}
	if response.Kind != "pong" {
		return fmt.Errorf("spyddb: ping answered %q", response.Kind)
	}
	return nil
}

// Cancel asks the server to stop a running statement.
func (c *Client) Cancel(id uint64) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false, errors.New("spyddb: the connection is closed")
	}
	response, err := c.exchangeBinaryFrame(c.writer.encodeCancel(id))
	if err != nil {
		return false, err
	}
	return response.Found, nil
}

// Close closes the connection.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	return c.conn.Close()
}

// Row is one row of a result, with the columns it was read with.
type Row struct {
	Columns []Column
	Values  []Value
}

// Column returns the column at `index`.
func (r Row) Column(index int) Column {
	if index < 0 || index >= len(r.Columns) {
		return Column{}
	}
	return r.Columns[index]
}

// Value returns the cell at `index`, or a NULL when it is out of range.
func (r Row) Value(index int) Value {
	if index < 0 || index >= len(r.Values) {
		return Value{Kind: KindNull}
	}
	return r.Values[index]
}

// ValueOf returns the cell in the named column.
func (r Row) ValueOf(name string) Value {
	for index, column := range r.Columns {
		if column.Name == name {
			return r.Value(index)
		}
	}
	return Value{Kind: KindNull}
}

// ---------------------------------------------------------------- the pool

// Pool is a set of connections reused across calls.
//
// It is what a server wants: opening a connection costs a TCP handshake and an
// authentication, and a request-per-connection client pays both every time.
type Pool struct {
	options Options
	mu      sync.Mutex
	idle    []*Client
	open    int
	closed  bool
	// MaxOpen bounds the connections the pool holds. Zero means unlimited.
	MaxOpen int
	// MaxIdle bounds the idle ones kept for reuse.
	MaxIdle int
	// MaxLifetime closes a connection older than this on return.
	MaxLifetime time.Duration
}

// NewPool makes a pool over a connection string.
func NewPool(dsn string, maxOpen, maxIdle int) (*Pool, error) {
	options, err := parseConnectionString(dsn)
	if err != nil {
		return nil, err
	}
	return &Pool{options: options, MaxOpen: maxOpen, MaxIdle: maxIdle}, nil
}

// Acquire takes a connection, opening one when the pool has none idle.
func (p *Pool) Acquire(ctx context.Context) (*Client, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, errors.New("spyddb: the pool is closed")
	}
	if n := len(p.idle); n > 0 {
		client := p.idle[n-1]
		p.idle = p.idle[:n-1]
		p.mu.Unlock()
		if p.MaxLifetime > 0 && time.Since(client.lastUsed) > p.MaxLifetime {
			client.Close()
			return p.Acquire(ctx)
		}
		return client, nil
	}
	if p.MaxOpen > 0 && p.open >= p.MaxOpen {
		p.mu.Unlock()
		return nil, errors.New("spyddb: the pool is full")
	}
	p.open++
	p.mu.Unlock()
	client, err := OpenWithOptions(p.options)
	if err != nil {
		p.mu.Lock()
		p.open--
		p.mu.Unlock()
		return nil, err
	}
	return client, nil
}

// Open reports how many connections the pool holds, idle or checked out.
//
// A caller uses it to see whether a pool is doing its job: a serial workload
// should not grow it.
func (p *Pool) Open() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.open
}

// Release returns a connection to the pool.
func (p *Pool) Release(client *Client) {
	if client == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || (p.MaxIdle > 0 && len(p.idle) >= p.MaxIdle) {
		client.Close()
		p.open--
		return
	}
	p.idle = append(p.idle, client)
}

// Discard closes a broken connection rather than returning it to idle.
func (p *Pool) Discard(client *Client) {
	if client == nil {
		return
	}
	_ = client.Close()
	p.mu.Lock()
	if p.open > 0 {
		p.open--
	}
	p.mu.Unlock()
}

// Query takes a connection, runs a statement and returns the connection.
func (p *Pool) Query(ctx context.Context, sql string, parameters ...any) ([]Row, error) {
	client, err := p.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := client.Query(ctx, sql, parameters...)
	var serverErr *Error
	if err != nil && !errors.As(err, &serverErr) {
		p.Discard(client)
	} else {
		p.Release(client)
	}
	return rows, err
}

// Exec takes a connection, runs a statement and returns the connection.
func (p *Pool) Exec(ctx context.Context, sql string, parameters ...any) (uint64, error) {
	client, err := p.Acquire(ctx)
	if err != nil {
		return 0, err
	}
	affected, err := client.Exec(ctx, sql, parameters...)
	var serverErr *Error
	if err != nil && !errors.As(err, &serverErr) {
		p.Discard(client)
	} else {
		p.Release(client)
	}
	return affected, err
}

// Prepare analyzes a statement using a pooled connection.
func (p *Pool) Prepare(ctx context.Context, sql string) (*PreparedStatement, error) {
	client, err := p.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	stmt, err := client.Prepare(ctx, sql)
	var serverErr *Error
	if err != nil && !errors.As(err, &serverErr) {
		p.Discard(client)
	} else {
		p.Release(client)
	}
	return stmt, err
}

// QueryPrepared executes a prepared statement on a pooled connection.
func (p *Pool) QueryPrepared(ctx context.Context, stmt *PreparedStatement, parameters ...any) ([]Row, error) {
	client, err := p.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := client.QueryPrepared(ctx, stmt, parameters...)
	var serverErr *Error
	if err != nil && !errors.As(err, &serverErr) {
		p.Discard(client)
	} else {
		p.Release(client)
	}
	return rows, err
}

// Close closes every idle connection.
func (p *Pool) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	for _, client := range p.idle {
		client.Close()
	}
	p.open -= len(p.idle)
	p.idle = nil
	return nil
}
