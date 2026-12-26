package encoding

import (
	"bytes"
	"strconv"
	"testing"
)

func BenchmarkDecodeBlock(b *testing.B) {
	var raw []byte
	for i := range 4096 {
		raw = append(raw, "service=checkout route=/orders id="...)
		raw = strconv.AppendInt(raw, int64(i), 10)
	}
	block, err := CompressBlock(nil, raw)
	if err != nil {
		b.Fatal(err)
	}
	decode := func(dst []byte) bool {
		got, err := DecompressBlock(dst[:0], block, len(raw))
		return err == nil && bytes.Equal(got, raw)
	}
	b.Run("serial", func(b *testing.B) {
		b.SetBytes(int64(len(raw)))
		dst := make([]byte, 0, len(raw))
		for b.Loop() {
			if !decode(dst) {
				b.Fatal("decode mismatch")
			}
		}
	})
	b.Run("parallel", func(b *testing.B) {
		b.SetBytes(int64(len(raw)))
		b.RunParallel(func(pb *testing.PB) {
			dst := make([]byte, 0, len(raw))
			for pb.Next() {
				if !decode(dst) {
					b.Error("decode mismatch")
					return
				}
			}
		})
	})
}
