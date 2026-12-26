package encoding

import (
	"bytes"
	"encoding/binary"
	"math"
	"slices"
	"strings"
	"testing"
)

func TestUniformDictWireFormat(t *testing.T) {
	got, err := EncodeDict([]byte{0xff}, []string{"xy", "xy", "xy"})
	want := []byte{0xff, 3, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 'x', 'y'}
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("got %x, %v, want %x", got, err, want)
	}
	rows, err := DecodeDictAt(got[1:], []uint32{2, 0})
	if err != nil || !slices.Equal(rows, []string{"xy", "xy"}) {
		t.Fatalf("constant rows: %v %v", rows, err)
	}
	if _, err := DecodeDictAt(got[1:], []uint32{3}); err != ErrCorrupt {
		t.Fatalf("out-of-bounds constant row: %v", err)
	}
	if _, err := DecodeDictAt(got[1:len(got)-1], []uint32{0}); err != ErrTruncated {
		t.Fatalf("truncated constant: %v", err)
	}
	tooLong := strings.Repeat("x", MaxStringLen+1)
	for _, values := range [][]string{{tooLong, tooLong}, {"", tooLong}} {
		if out, err := EncodeDict([]byte{42}, values); err != ErrLimitExceeded || !bytes.Equal(out, []byte{42}) {
			t.Fatalf("got %d bytes and %v on limit", len(out), err)
		}
	}
}

func TestSparseDictOwnership(t *testing.T) {
	values := []string{"alpha", "", "β", "c", "d", "e", "f", "g", "h", "i", "j", "k", "alpha"}
	data, err := EncodeDict(nil, values)
	if err != nil {
		t.Fatal(err)
	}
	rows := []uint32{12, 0, 1, 2, 12}
	out, err := DecodeDictAt(data, rows)
	if err != nil {
		t.Fatal(err)
	}
	clear(data)
	for i, r := range rows {
		if out[i] != values[r] {
			t.Fatalf("row %d got %q, want %q", r, out[i], values[r])
		}
	}
}

func TestSparseDictValidation(t *testing.T) {
	data, err := EncodeDict(nil, []string{"a", "b", "c", "d", "e"})
	if err != nil {
		t.Fatal(err)
	}
	for i := range len(data) {
		if _, err := DecodeDictAt(data[:i], []uint32{0}); err != ErrTruncated {
			t.Fatalf("prefix %d: %v", i, err)
		}
	}
	if _, err := DecodeDictAt(data, []uint32{5}); err != ErrCorrupt {
		t.Fatalf("invalid row: %v", err)
	}
	data[len(data)-2] |= 0xe0
	if _, err := DecodeDictAt(data, []uint32{0}); err != ErrCorrupt {
		t.Fatalf("invalid ID: %v", err)
	}
	binary.LittleEndian.PutUint32(data[8:12], MaxStringLen+1)
	if _, err := DecodeDictAt(data, []uint32{4}); err != ErrLimitExceeded {
		t.Fatalf("unselected oversized entry: %v", err)
	}
}

func TestDeltaWidthBoundaries(t *testing.T) {
	for _, dod := range []int64{math.MinInt64, -524288, -524287, -2048, -2047, -256, -255, -64, -63, 0, 64, 65, 256, 257, 2048, 2049, 524288, 524289, math.MaxInt64} {
		for zeros := range 8 {
			values := make([]int64, zeros+3)
			last := len(values) - 1
			values[last] = dod
			data, err := EncodeTimestamps(nil, values)
			if err != nil {
				t.Fatal(err)
			}
			all, err := DecodeTimestamps(data)
			if err != nil || !slices.Equal(all, values) {
				t.Fatalf("zero count %d delta %d: %v %v", zeros, dod, all, err)
			}
			rows := []uint32{uint32(last), uint32(last)}
			selected, err := DecodeTimestampsAt(data, rows)
			if err != nil || !slices.Equal(selected, []int64{dod, dod}) {
				t.Fatalf("delta %d: %v %v", dod, selected, err)
			}
			if _, err := DecodeTimestampsAt(data[:len(data)-1], rows); err != ErrTruncated {
				t.Fatalf("truncated delta %d: %v", dod, err)
			}
		}
	}
}

func TestDecodeAtRejectsUnsortedRows(t *testing.T) {
	tsData, err := EncodeTimestamps(nil, []int64{10, 20, 30})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeTimestampsAt(tsData, []uint32{2, 0}); err != ErrCorrupt {
		t.Fatalf("DecodeTimestampsAt unsorted err = %v, want ErrCorrupt", err)
	}
	if _, err := DecodeTimestampsAt(tsData, []uint32{99, 0}); err != ErrCorrupt {
		t.Fatalf("DecodeTimestampsAt out-of-range+unsorted err = %v, want ErrCorrupt", err)
	}

	fltData, err := EncodeFloats(nil, []float64{1.5, 2.5, 3.5})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeFloatsAt(fltData, []uint32{2, 0}); err != ErrCorrupt {
		t.Fatalf("DecodeFloatsAt unsorted err = %v, want ErrCorrupt", err)
	}
	if _, err := DecodeFloatsAt(fltData, []uint32{99, 0}); err != ErrCorrupt {
		t.Fatalf("DecodeFloatsAt out-of-range+unsorted err = %v, want ErrCorrupt", err)
	}
}

func TestDictFilterValidation(t *testing.T) {
	for _, values := range [][]string{{"a", "a"}, {"a", "b"}, {"a", "b", "c"}} {
		data, err := EncodeDict(nil, values)
		if err != nil {
			t.Fatal(err)
		}
		n := len(values)
		if got, err := DecodeDictIfPresent(data, n, "a"); err != nil || !slices.Equal(got, values) {
			t.Fatalf("hit: %v, %v", got, err)
		}
		if got, err := DecodeDictIfPresent(data, n, "missing"); err != nil || got != nil {
			t.Fatalf("miss: %v, %v", got, err)
		}
		if _, err := DecodeDictIfPresent(data, n+1, "missing"); err != ErrCorrupt {
			t.Fatalf("wrong length: %v", err)
		}
		if _, err := DecodeDictIfPresent(data[:len(data)-1], n, "missing"); err != ErrTruncated {
			t.Fatalf("short column: %v", err)
		}
		if n == 3 {
			data[len(data)-1] |= 0xc0
			if _, err := DecodeDictIfPresent(data, n, "missing"); err != ErrCorrupt {
				t.Fatalf("invalid ID on miss: %v", err)
			}
		}
	}
}
