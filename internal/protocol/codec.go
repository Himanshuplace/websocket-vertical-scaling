package protocol

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
)

// WireFormat selects how data-plane ticks are serialized.
type WireFormat uint8

const (
	WireJSON   WireFormat = iota // verbose, debuggable, language-agnostic
	WireBinary                   // compact fixed layout, CPU/bandwidth optimal
)

// ParseWireFormat maps a config string to a WireFormat.
func ParseWireFormat(s string) (WireFormat, error) {
	switch s {
	case "json":
		return WireJSON, nil
	case "binary":
		return WireBinary, nil
	default:
		return 0, fmt.Errorf("unknown wire format %q", s)
	}
}

var errShortBuffer = errors.New("protocol: buffer too short for tick")

// --- Binary layout ----------------------------------------------------------
//
// We use a fixed, self-describing-enough layout with NO reflection and NO
// allocations on the hot path. All multi-byte integers are big-endian (network
// byte order) so the format is portable and readable in a packet capture.
//
//   offset  size  field
//   ------  ----  -----------------------------------------------------------
//   0       1     symbol length L (uint8, 1..255)
//   1       L     symbol bytes (ASCII)
//   1+L     8     seq      (uint64)
//   9+L     8     priceE4  (int64, two's complement)
//   17+L    8     tsNanos  (int64)
//   ------  ----
//   total = 25 + L bytes
//
// An "INFY" tick is 29 bytes binary vs ~55-60 bytes of compact JSON: roughly a
// ~2x bandwidth reduction (up to ~3x once JSON carries long symbols/wide ints),
// and — more importantly — far less GC pressure, because the encoder writes into
// a caller-supplied buffer instead of allocating maps. See docs/07 Part A for
// the full size arithmetic.

const binaryFixedOverhead = 1 + 8 + 8 + 8 // everything except the symbol bytes

// BinarySize returns the exact encoded size of t in binary form.
func BinarySize(t Tick) int { return binaryFixedOverhead + len(t.Symbol) }

// EncodeTickBinary writes t into dst and returns the number of bytes written.
// dst must be at least BinarySize(t) long; callers reuse a pooled buffer so the
// hot path performs zero heap allocations.
func EncodeTickBinary(dst []byte, t Tick) (int, error) {
	n := BinarySize(t)
	if len(t.Symbol) == 0 || len(t.Symbol) > 255 {
		return 0, fmt.Errorf("protocol: symbol length %d out of range", len(t.Symbol))
	}
	if len(dst) < n {
		return 0, errShortBuffer
	}
	dst[0] = byte(len(t.Symbol))
	off := 1
	off += copy(dst[off:], t.Symbol)
	binary.BigEndian.PutUint64(dst[off:], t.Seq)
	off += 8
	binary.BigEndian.PutUint64(dst[off:], uint64(t.PriceE4))
	off += 8
	binary.BigEndian.PutUint64(dst[off:], uint64(t.TsNanos))
	off += 8
	return off, nil
}

// DecodeTickBinary parses a binary tick from src.
func DecodeTickBinary(src []byte) (Tick, error) {
	var t Tick
	if len(src) < 1 {
		return t, errShortBuffer
	}
	l := int(src[0])
	if len(src) < binaryFixedOverhead+l {
		return t, errShortBuffer
	}
	off := 1
	t.Symbol = string(src[off : off+l])
	off += l
	t.Seq = binary.BigEndian.Uint64(src[off:])
	off += 8
	t.PriceE4 = int64(binary.BigEndian.Uint64(src[off:]))
	off += 8
	t.TsNanos = int64(binary.BigEndian.Uint64(src[off:]))
	return t, nil
}

// EncodeTick encodes t in the requested wire format, returning a fresh slice.
// The hot broadcast path uses EncodeTickBinary with a pooled buffer instead;
// this convenience wrapper is for tests, the JSON path, and low-volume callers.
func EncodeTick(f WireFormat, t Tick) ([]byte, error) {
	switch f {
	case WireBinary:
		buf := make([]byte, BinarySize(t))
		_, err := EncodeTickBinary(buf, t)
		return buf, err
	case WireJSON:
		return json.Marshal(t)
	default:
		return nil, fmt.Errorf("unknown wire format %d", f)
	}
}

// DecodeTick parses a tick that was encoded with EncodeTick.
func DecodeTick(f WireFormat, b []byte) (Tick, error) {
	switch f {
	case WireBinary:
		return DecodeTickBinary(b)
	case WireJSON:
		var t Tick
		err := json.Unmarshal(b, &t)
		return t, err
	default:
		return Tick{}, fmt.Errorf("unknown wire format %d", f)
	}
}
