package encoding

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"math/rand/v2"
	"reflect"
	"sync"
	"testing"
)

func TestBitstreamBoundaries(t *testing.T) {
	type item struct {
		val   uint64
		nbits uint8
	}
	items := []item{
		{0, 0},
		{1, 1},
		{0, 1},
		{0x5A, 7},
		{0xFF, 8},
		{0x1AB, 9},
		{0x7FFF, 15},
		{0xBEEF, 16},
		{0x7FFFFFFF, 31},
		{0xDEADBEEF, 32},
		{0x7FFFFFFFFFFFFFFF, 63},
		{0xFEDCBA9876543210, 64},
		{1, 1},
		{0xFFFFFFFFFFFFFFFF, 64},
		{0b101, 3},
	}

	bw := NewBitWriter(nil)
	for _, it := range items {
		if it.nbits == 1 {
			bw.WriteBit(it.val == 1)
		} else {
			bw.WriteBits(it.val, it.nbits)
		}
	}
	buf := bw.Finish()

	br := NewBitReader(buf)
	for i, it := range items {
		var got uint64
		var err error
		if it.nbits == 1 {
			var b bool
			b, err = br.ReadBit()
			if b {
				got = 1
			}
		} else {
			got, err = br.ReadBits(it.nbits)
		}
		if err != nil {
			t.Fatalf("item %d (%d bits): unexpected err: %v", i, it.nbits, err)
		}
		if got != it.val {
			t.Fatalf("item %d (%d bits): got %x, want %x", i, it.nbits, got, it.val)
		}
	}

	if _, err := br.ReadBits(65); !errors.Is(err, ErrInvalidBitCount) {
		t.Fatalf("ReadBits(65) err = %v, want %v", err, ErrInvalidBitCount)
	}
	if _, err := br.ReadBits(16); !errors.Is(err, ErrTruncated) {
		t.Fatalf("exhausted ReadBits err = %v, want %v", err, ErrTruncated)
	}
}

func TestWriteBitsMatchesIndividualBits(t *testing.T) {
	const value uint64 = 0xfedcba9876543211
	for offset := range 8 {
		for width := uint8(0); width <= 65; width++ {
			got, want := NewBitWriter(nil), NewBitWriter(nil)
			for range offset {
				got.WriteBit(false)
				want.WriteBit(false)
			}
			got.WriteBits(value, width)
			for n := min(width, 64); n > 0; n-- {
				want.WriteBit(value&(1<<(n-1)) != 0)
			}
			if !bytes.Equal(got.Finish(), want.Finish()) {
				t.Fatalf("bit offset %d, width %d", offset, width)
			}
		}
	}
}

func TestReadBitsMatchesIndividualBits(t *testing.T) {
	data := []byte{0x83, 0x6a, 0xf0, 0x15, 0x9b, 0x27, 0xdb, 0x04, 0xed}
	for size := 0; size <= len(data); size++ {
		for offset := 0; offset <= min(7, size*8); offset++ {
			start := NewBitReader(data[:size])
			for range offset {
				start.ReadBit()
			}
			for width := uint8(0); width <= 65; width++ {
				reader, reference := *start, *start
				var want uint64
				var wantErr error
				switch {
				case width > 64:
					wantErr = ErrInvalidBitCount
				case int(width) > reference.RemainingBits():
					wantErr = ErrTruncated
				default:
					for range width {
						bit, _ := reference.ReadBit()
						want <<= 1
						if bit {
							want |= 1
						}
					}
				}
				got, err := reader.ReadBits(width)
				if got != want || err != wantErr || reader.RemainingBits() != reference.RemainingBits() {
					t.Fatalf("size %d, offset %d, width %d: got (%x, %v, %d bits left), want (%x, %v, %d bits left)", size, offset, width, got, err, reader.RemainingBits(), want, wantErr, reference.RemainingBits())
				}
			}
		}
	}
}

func TestDeltaOfDeltaRoundTrip(t *testing.T) {
	regular := make([]int64, 1000)
	base := int64(1733400000000000000)
	for i := range regular {
		regular[i] = base + int64(i)*10_000_000
	}

	cases := []struct {
		name string
		vals []int64
	}{
		{name: "empty", vals: nil},
		{name: "single", vals: []int64{base}},
		{name: "two", vals: []int64{base, base + 500}},
		{name: "regular-1000", vals: regular},
		{name: "duplicates", vals: []int64{base, base, base, base, base}},
		{name: "out-of-order", vals: []int64{1000, 1050, 1020, 1020, 900, 1500, 1499, 1000000000}},
		{name: "all-buckets", vals: []int64{
			0, 100, 200,
			200 + 100 - 63,
			200 + 100 - 63 + 37 + 64,
			1000, 1000 + 256, 1000 + 256 + 256 - 255,
			5000, 5000 + 2048,
			100000, 100000 + 500000,
			math.MaxInt64, math.MinInt64, math.MaxInt64, 0, math.MinInt64,
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			enc, err := EncodeTimestamps(nil, tc.vals)
			if err != nil {
				t.Fatalf("EncodeTimestamps failed: %v", err)
			}
			if tc.name == "regular-1000" {
				bytesPerVal := float64(len(enc)) / float64(len(tc.vals))
				if bytesPerVal >= 2.0 {
					t.Fatalf("regular timestamps = %.3f bytes/val, want < 2.0", bytesPerVal)
				}
			}

			got, err := DecodeTimestamps(enc)
			if err != nil {
				t.Fatalf("DecodeTimestamps failed: %v", err)
			}
			if !reflect.DeepEqual(got, tc.vals) {
				t.Fatalf("round-trip mismatch:\ngot:  %v\nwant: %v", got, tc.vals)
			}

			if len(tc.vals) > 0 {
				if _, err := DecodeTimestamps(enc[:len(enc)-1]); !errors.Is(err, ErrTruncated) {
					t.Fatalf("truncated decode err = %v, want %v", err, ErrTruncated)
				}
			}
		})
	}
}

func TestGorillaFloatRoundTrip(t *testing.T) {
	cases := []struct {
		name string
		vals []float64
	}{
		{name: "empty", vals: nil},
		{name: "single", vals: []float64{3.14159}},
		{name: "constant", vals: []float64{42.5, 42.5, 42.5, 42.5, 42.5}},
		{name: "steady-drift", vals: []float64{10.0, 10.1, 10.2, 10.25, 10.25, 10.15, 10.05}},
		{name: "edge-values", vals: []float64{
			0.0,
			math.Copysign(0, -1),
			math.Inf(1),
			math.Inf(-1),
			math.NaN(),
			math.NaN(),
			math.SmallestNonzeroFloat64,
			math.MaxFloat64,
			-math.MaxFloat64,
			math.Float64frombits(0x0000000000000001),
			math.Float64frombits(0x8000000000000000),
			math.Float64frombits(0x7FF8000000000001),
			math.Float64frombits(0x7FF8000000000002),
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			enc, err := EncodeFloats(nil, tc.vals)
			if err != nil {
				t.Fatalf("EncodeFloats failed: %v", err)
			}
			got, err := DecodeFloats(enc)
			if err != nil {
				t.Fatalf("DecodeFloats failed: %v", err)
			}
			if len(got) != len(tc.vals) {
				t.Fatalf("len(got) = %d, want %d", len(got), len(tc.vals))
			}
			for i := range tc.vals {
				if math.Float64bits(got[i]) != math.Float64bits(tc.vals[i]) {
					t.Fatalf("idx %d bits = %016x, want %016x", i, math.Float64bits(got[i]), math.Float64bits(tc.vals[i]))
				}
			}
		})
	}

	bad := make([]byte, 0, 16)
	bad = binary.LittleEndian.AppendUint32(bad, 2)
	bw := NewBitWriter(bad)
	bw.WriteBits(math.Float64bits(1.0), 64)
	bw.WriteBit(true)
	bw.WriteBit(false)
	if _, err := DecodeFloats(bw.Finish()); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("uninitialized window err = %v, want %v", err, ErrCorrupt)
	}
}

func TestDictEncodeDecode(t *testing.T) {
	repeated := make([]string, 500)
	for i := range repeated {
		repeated[i] = "checkout"
	}

	cases := []struct {
		name string
		vals []string
	}{
		{name: "empty", vals: nil},
		{name: "single-constant", vals: repeated},
		{name: "low-cardinality", vals: []string{"auth", "checkout", "payments", "checkout", "auth", "db", "checkout"}},
		{name: "all-unique", vals: []string{"a", "b", "c", "d", "e"}},
		{name: "empty-and-utf8", vals: []string{"", "GET /café", "", "München", "GET /café"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			enc, err := EncodeDict(nil, tc.vals)
			if err != nil {
				t.Fatalf("EncodeDict failed: %v", err)
			}
			if tc.name == "single-constant" && len(enc) != 8+4+len("checkout") {
				t.Fatalf("constant dict len = %d, want %d", len(enc), 8+4+len("checkout"))
			}

			got, err := DecodeDict(enc)
			if err != nil {
				t.Fatalf("DecodeDict failed: %v", err)
			}
			if !reflect.DeepEqual(got, tc.vals) {
				t.Fatalf("round-trip mismatch:\ngot:  %v\nwant: %v", got, tc.vals)
			}
		})
	}
}

func TestZstdBlockRoundTrip(t *testing.T) {
	raw := bytes.Repeat([]byte("service=checkout status=ok route=/v1/orders\n"), 200)
	compressed, err := CompressBlock(nil, raw)
	if err != nil {
		t.Fatalf("CompressBlock failed: %v", err)
	}
	if len(compressed) >= len(raw) {
		t.Fatalf("compressed len %d >= raw len %d", len(compressed), len(raw))
	}

	got, err := DecompressBlock(nil, compressed, 0)
	if err != nil {
		t.Fatalf("DecompressBlock failed: %v", err)
	}
	if !bytes.Equal(got, raw) {
		t.Fatalf("decompressed mismatch")
	}

	if _, err := DecompressBlock(nil, compressed, 64); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("DecompressBlock over limit err = %v, want %v", err, ErrLimitExceeded)
	}

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				c, err := CompressBlock(nil, raw)
				if err != nil {
					t.Errorf("concurrent CompressBlock: %v", err)
					return
				}
				d, err := DecompressBlock(nil, c, 0)
				if err != nil || !bytes.Equal(d, raw) {
					t.Errorf("concurrent DecompressBlock: err=%v eq=%v", err, bytes.Equal(d, raw))
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestCodecsRandomized(t *testing.T) {
	vocab := []string{"", "checkout", "auth", "payments", "inventory", "gateway", "GET /orders", "POST /pay", "café"}

	for seed := uint64(0); seed < 1000; seed++ {
		rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
		n := rng.IntN(64)

		ts := make([]int64, n)
		cur := int64(1733400000000000000)
		for i := range ts {
			switch rng.IntN(5) {
			case 0:
				cur += 10_000_000
			case 1:
				cur += 10_000_000 + int64(rng.IntN(128)-63)
			case 2:
				cur += int64(rng.IntN(4096) - 2047)
			case 3:
			default:
				cur = int64(rng.Uint64())
			}
			ts[i] = cur
		}
		if n == 0 {
			ts = nil
		}

		encTS, err := EncodeTimestamps(nil, ts)
		if err != nil {
			t.Fatalf("seed %d EncodeTimestamps: %v", seed, err)
		}
		gotTS, err := DecodeTimestamps(encTS)
		if err != nil {
			t.Fatalf("seed %d DecodeTimestamps: %v", seed, err)
		}
		if !reflect.DeepEqual(gotTS, ts) {
			t.Fatalf("seed %d timestamps mismatch", seed)
		}

		flts := make([]float64, n)
		v := rng.Float64() * 100
		for i := range flts {
			switch rng.IntN(6) {
			case 0:
			case 1:
				v += (rng.Float64() - 0.5) * 0.01
			case 2:
				v = math.NaN()
			case 3:
				v = math.Inf(1)
			case 4:
				v = math.Copysign(0, -1)
			default:
				v = math.Float64frombits(rng.Uint64())
			}
			flts[i] = v
		}
		if n == 0 {
			flts = nil
		}

		encF, err := EncodeFloats(nil, flts)
		if err != nil {
			t.Fatalf("seed %d EncodeFloats: %v", seed, err)
		}
		gotF, err := DecodeFloats(encF)
		if err != nil {
			t.Fatalf("seed %d DecodeFloats: %v", seed, err)
		}
		if len(gotF) != len(flts) {
			t.Fatalf("seed %d floats len = %d, want %d", seed, len(gotF), len(flts))
		}
		for i := range flts {
			if math.Float64bits(gotF[i]) != math.Float64bits(flts[i]) {
				t.Fatalf("seed %d float[%d] bits mismatch", seed, i)
			}
		}

		strs := make([]string, n)
		for i := range strs {
			strs[i] = vocab[rng.IntN(len(vocab))]
		}
		if n == 0 {
			strs = nil
		}

		encS, err := EncodeDict(nil, strs)
		if err != nil {
			t.Fatalf("seed %d EncodeDict: %v", seed, err)
		}
		gotS, err := DecodeDict(encS)
		if err != nil {
			t.Fatalf("seed %d DecodeDict: %v", seed, err)
		}
		if !reflect.DeepEqual(gotS, strs) {
			t.Fatalf("seed %d dict mismatch", seed)
		}
	}
}

func FuzzGorillaDecode(f *testing.F) {
	if seed, err := EncodeFloats(nil, []float64{1.0, 1.5, 1.5, math.NaN(), math.Inf(-1)}); err == nil {
		f.Add(seed)
	}
	f.Add([]byte{})
	f.Add([]byte{0, 0, 0, 0})

	f.Fuzz(func(t *testing.T, data []byte) {
		vals, err := DecodeFloats(data)
		if err != nil {
			return
		}
		re, err := EncodeFloats(nil, vals)
		if err != nil {
			t.Fatalf("re-encode failed: %v", err)
		}
		vals2, err := DecodeFloats(re)
		if err != nil {
			t.Fatalf("re-decode failed: %v", err)
		}
		if len(vals) != len(vals2) {
			t.Fatalf("len mismatch")
		}
		for i := range vals {
			if math.Float64bits(vals[i]) != math.Float64bits(vals2[i]) {
				t.Fatalf("round-trip bits mismatch at %d", i)
			}
		}
	})
}

func FuzzTimestampDecode(f *testing.F) {
	if seed, err := EncodeTimestamps(nil, []int64{1000, 2000, 3000, 3005, 2900}); err == nil {
		f.Add(seed)
	}
	f.Add([]byte{})
	f.Add([]byte{0, 0, 0, 0})

	f.Fuzz(func(t *testing.T, data []byte) {
		ts, err := DecodeTimestamps(data)
		if err != nil {
			return
		}
		re, err := EncodeTimestamps(nil, ts)
		if err != nil {
			t.Fatalf("re-encode failed: %v", err)
		}
		ts2, err := DecodeTimestamps(re)
		if err != nil {
			t.Fatalf("re-decode failed: %v", err)
		}
		if !reflect.DeepEqual(ts, ts2) {
			t.Fatalf("round-trip mismatch")
		}
	})
}

func FuzzDictDecode(f *testing.F) {
	if seed, err := EncodeDict(nil, []string{"checkout", "auth", "checkout"}); err == nil {
		f.Add(seed)
	}
	f.Add([]byte{})
	f.Add([]byte{0, 0, 0, 0, 0, 0, 0, 0})

	f.Fuzz(func(t *testing.T, data []byte) {
		vals, err := DecodeDict(data)
		if err != nil {
			return
		}
		re, err := EncodeDict(nil, vals)
		if err != nil {
			t.Fatalf("re-encode failed: %v", err)
		}
		vals2, err := DecodeDict(re)
		if err != nil {
			t.Fatalf("re-decode failed: %v", err)
		}
		if !reflect.DeepEqual(vals, vals2) {
			t.Fatalf("round-trip mismatch")
		}
	})
}

func BenchmarkTimestampEncode(b *testing.B) {
	ts := make([]int64, 10000)
	cur := int64(1733400000000000000)
	for i := range ts {
		cur += 10_000_000 + int64((i%5)-2)
		ts[i] = cur
	}
	buf := make([]byte, 0, 64<<10)
	var outLen int

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		buf, err = EncodeTimestamps(buf[:0], ts)
		if err != nil {
			b.Fatal(err)
		}
		outLen = len(buf)
	}
	b.ReportMetric(float64(outLen)/float64(len(ts)), "bytes/val")
}

func BenchmarkGorillaFloatEncode(b *testing.B) {
	vals := make([]float64, 10000)
	for i := range vals {
		vals[i] = 100.0 + float64(i%50)*0.25
	}
	buf := make([]byte, 0, 64<<10)
	var outLen int

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		buf, err = EncodeFloats(buf[:0], vals)
		if err != nil {
			b.Fatal(err)
		}
		outLen = len(buf)
	}
	b.ReportMetric(float64(outLen)/float64(len(vals)), "bytes/val")
}

func TestDecodeAtMatchesFullDecode(t *testing.T) {
	ts := make([]int64, 500)
	flts := make([]float64, 500)
	strs := make([]string, 500)
	vocab := []string{"checkout", "auth", "payments", "gateway", "inventory", "café"}
	for i := range ts {
		ts[i] = 1733400000000000000 + int64(i)*1_000_000 + int64((i%7)-3)
		flts[i] = 10.0 + float64(i)*0.125
		if i == 17 {
			flts[i] = math.NaN()
		}
		if i == 311 {
			flts[i] = math.Copysign(0, -1)
		}
		strs[i] = vocab[i%len(vocab)]
	}

	encTS, err := EncodeTimestamps(nil, ts)
	if err != nil {
		t.Fatal(err)
	}
	encF, err := EncodeFloats(nil, flts)
	if err != nil {
		t.Fatal(err)
	}
	encS, err := EncodeDict(nil, strs)
	if err != nil {
		t.Fatal(err)
	}

	rows := []uint32{0, 1, 2, 17, 63, 64, 128, 311, 499}
	gotTS, err := DecodeTimestampsAt(encTS, rows)
	if err != nil {
		t.Fatalf("DecodeTimestampsAt: %v", err)
	}
	gotF, err := DecodeFloatsAt(encF, rows)
	if err != nil {
		t.Fatalf("DecodeFloatsAt: %v", err)
	}
	gotS, err := DecodeDictAt(encS, rows)
	if err != nil {
		t.Fatalf("DecodeDictAt: %v", err)
	}

	for k, r := range rows {
		if gotTS[k] != ts[r] {
			t.Fatalf("ts[%d] = %d, want %d", r, gotTS[k], ts[r])
		}
		if math.Float64bits(gotF[k]) != math.Float64bits(flts[r]) {
			t.Fatalf("flt[%d] bits mismatch", r)
		}
		if gotS[k] != strs[r] {
			t.Fatalf("str[%d] = %q, want %q", r, gotS[k], strs[r])
		}
	}
}
