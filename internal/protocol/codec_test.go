package protocol

import "testing"

func TestBinaryRoundTrip(t *testing.T) {
	cases := []Tick{
		{Symbol: "INFY", Seq: 1, PriceE4: 1_500_2500, TsNanos: 1_700_000_000_000_000_000},
		{Symbol: "RELIANCE", Seq: 9_999_999, PriceE4: 28_345_0000, TsNanos: 123},
		{Symbol: "A", Seq: 0, PriceE4: -5_0000, TsNanos: 0}, // negative price exercises int64 path
	}
	for _, in := range cases {
		buf := make([]byte, BinarySize(in))
		n, err := EncodeTickBinary(buf, in)
		if err != nil {
			t.Fatalf("encode %v: %v", in, err)
		}
		if n != BinarySize(in) {
			t.Fatalf("size mismatch: got %d want %d", n, BinarySize(in))
		}
		out, err := DecodeTickBinary(buf)
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		if out != in {
			t.Fatalf("roundtrip mismatch:\n got %+v\nwant %+v", out, in)
		}
	}
}

func TestJSONRoundTrip(t *testing.T) {
	in := Tick{Symbol: "TCS", Seq: 42, PriceE4: 3_000_0000, TsNanos: 555}
	b, err := EncodeTick(WireJSON, in)
	if err != nil {
		t.Fatal(err)
	}
	out, err := DecodeTick(WireJSON, b)
	if err != nil {
		t.Fatal(err)
	}
	if out != in {
		t.Fatalf("got %+v want %+v", out, in)
	}
}

func TestBinaryShortBuffer(t *testing.T) {
	in := Tick{Symbol: "INFY", Seq: 1, PriceE4: 1, TsNanos: 1}
	short := make([]byte, BinarySize(in)-1)
	if _, err := EncodeTickBinary(short, in); err == nil {
		t.Fatal("expected error for short buffer")
	}
	if _, err := DecodeTickBinary([]byte{0x04, 'I'}); err == nil {
		t.Fatal("expected error decoding truncated record")
	}
}

func TestPriceFixedPoint(t *testing.T) {
	// 1500.25 must survive as exactly 15002500 tenths-of-paisa, no float drift.
	tk := Tick{PriceE4: 1500_2500}
	if got := tk.Price(); got != 1500.25 {
		t.Fatalf("price display: got %v want 1500.25", got)
	}
}
