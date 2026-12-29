package storage

import (
	"bytes"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/pranav718/sabi/internal/encoding"
	"github.com/pranav718/sabi/internal/model"
)

func assertAttrScratchCleared(t *testing.T, s *attrScratch) {
	t.Helper()
	for i, v := range s.keys[:cap(s.keys)] {
		if v != "" {
			t.Fatalf("attrScratch.keys[%d] retained string %q", i, v)
		}
	}
	for i, v := range s.strs[:cap(s.strs)] {
		if v != "" {
			t.Fatalf("attrScratch.strs[%d] retained string %q", i, v)
		}
	}
}

func makeTestAttrs(n int) []model.Attribute {
	vals := make([]model.Attribute, n)
	for i := range vals {
		switch i % 5 {
		case 0:
			vals[i] = model.StringAttr("a", "x")
		case 1:
			vals[i] = model.StringAttr("β", "yyy")
		case 2:
			vals[i] = model.IntAttr("i", int64(i)*-99)
		case 3:
			vals[i] = model.FloatAttr("f", math.Float64frombits(uint64(i)*0x123456789abcd))
		case 4:
			vals[i] = model.BoolAttr("b", i%2 == 0)
		}
	}
	return vals
}

func TestAttrScratchParityAndRetention(t *testing.T) {
	var scratch attrScratch
	var buf []byte
	prefix := []byte{1, 2, 3}

	for _, n := range []int{0, 1, 17, 1024, attrChunkSize + 3, 25, 0} {
		vals := makeTestAttrs(n)
		rows := [][]model.Attribute{nil, vals[:n/2], nil, vals[n/2:]}

		got, err := scratch.encode(append(buf[:0], prefix...), rows)
		if err != nil {
			t.Fatalf("n=%d scratch.encode: %v", n, err)
		}
		assertAttrScratchCleared(t, &scratch)

		want, err := encodeAttrColumn(append([]byte(nil), prefix...), rows)
		if err != nil {
			t.Fatalf("n=%d encodeAttrColumn: %v", n, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("n=%d byte mismatch: got=%d want=%d", n, len(got), len(want))
		}

		// Exercise a chunk boundary above, then check decoded rows on smaller samples.
		if n <= 1024 {
			decoded, err := decodeAttrColumn(got[len(prefix):], len(rows))
			if err != nil {
				t.Fatalf("n=%d decodeAttrColumn: %v", n, err)
			}
			for r := range rows {
				if len(rows[r]) == 0 && len(decoded[r]) == 0 {
					continue
				}
				if !reflect.DeepEqual(decoded[r], rows[r]) {
					t.Fatalf("n=%d row %d round-trip mismatch", n, r)
				}
			}
		}
		buf = got
	}
}

func TestAttrScratchErrorPathsAndRetention(t *testing.T) {
	var scratch attrScratch
	// Seed scratch capacity with a valid encode first.
	seed := [][]model.Attribute{makeTestAttrs(32)}
	wantSeed, err := encodeAttrColumn(nil, seed)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := scratch.encode(nil, seed); err != nil {
		t.Fatal(err)
	}
	assertAttrScratchCleared(t, &scratch)

	cases := []struct {
		name    string
		attr    model.Attribute
		wantErr error
	}{
		{name: "zero_attr_type", attr: model.Attribute{Key: "bad", Type: 0}, wantErr: model.ErrInvalidAttrType},
		{name: "unknown_attr_type", attr: model.Attribute{Key: "bad", Type: 222}, wantErr: model.ErrInvalidAttrType},
		{name: "oversize_key", attr: model.StringAttr(strings.Repeat("k", encoding.MaxStringLen+1), "v"), wantErr: encoding.ErrLimitExceeded},
		{name: "oversize_value", attr: model.StringAttr("k", strings.Repeat("v", encoding.MaxStringLen+1)), wantErr: encoding.ErrLimitExceeded},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows := [][]model.Attribute{{model.StringAttr("retained_key", "retained_val"), tc.attr}}
			_, err := scratch.encode(nil, rows)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
			assertAttrScratchCleared(t, &scratch)
		})
	}

	// Scratch remains usable and byte-exact after errors.
	got, err := scratch.encode(nil, seed)
	if err != nil {
		t.Fatalf("encode after errors: %v", err)
	}
	if !bytes.Equal(got, wantSeed) {
		t.Fatalf("byte mismatch after error recovery: got=%d want=%d", len(got), len(wantSeed))
	}
	assertAttrScratchCleared(t, &scratch)
}
