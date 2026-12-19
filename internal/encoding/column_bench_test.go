package encoding

import (
	"math/rand/v2"
	"strconv"
	"testing"
)

func BenchmarkSpanColumns(b *testing.B) {
	const n = 4096
	rows := []uint32{1, 5, 128, n - 1}
	rng := rand.New(rand.NewPCG(12, 34))
	starts, durations := make([]int64, n), make([]int64, n)
	jitter := make([]int64, n)
	services, requests := make([]string, n), make([]string, n)
	names := []string{"gateway", "payments", "queue", "orders", "inventory", "auth", "catalog", "web"}
	for i := range starts {
		starts[i] = 1733400000000000000 + int64(i)*1000000
		durations[i] = rng.Int64N(100000000)
		jitter[i] = starts[i] + int64(i%11)
		services[i] = names[i%len(names)]
		requests[i] = "request-" + strconv.Itoa(i+10000)
	}
	for _, tc := range []struct {
		name   string
		values []int64
	}{{"starts", starts}, {"duration", durations}, {"jitter", jitter}} {
		buf, err := EncodeTimestamps(nil, tc.values)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name+"/write", func(b *testing.B) {
			dst := make([]byte, 0, len(buf))
			for b.Loop() {
				out, err := EncodeTimestamps(dst[:0], tc.values)
				if err != nil || len(out) != len(buf) {
					b.Fatal(err)
				}
			}
		})
		b.Run(tc.name+"/all", func(b *testing.B) {
			for b.Loop() {
				out, err := DecodeTimestamps(buf)
				if err != nil || len(out) != n || out[n-1] != tc.values[n-1] {
					b.Fatal(err)
				}
			}
		})
		b.Run(tc.name+"/four", func(b *testing.B) {
			for b.Loop() {
				out, err := DecodeTimestampsAt(buf, rows)
				if err != nil || len(out) != len(rows) || out[3] != tc.values[n-1] {
					b.Fatal(err)
				}
			}
		})
	}
	for _, tc := range []struct {
		name   string
		values []string
	}{{"status", make([]string, n)}, {"service", services}, {"request", requests}} {
		buf, err := EncodeDict(nil, tc.values)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name+"/write", func(b *testing.B) {
			dst := make([]byte, 0, len(buf))
			for b.Loop() {
				out, err := EncodeDict(dst[:0], tc.values)
				if err != nil || len(out) != len(buf) {
					b.Fatal(err)
				}
			}
		})
		b.Run(tc.name+"/all", func(b *testing.B) {
			for b.Loop() {
				out, err := DecodeDict(buf)
				if err != nil || len(out) != n || out[n-1] != tc.values[n-1] {
					b.Fatal(err)
				}
			}
		})
		b.Run(tc.name+"/four", func(b *testing.B) {
			for b.Loop() {
				out, err := DecodeDictAt(buf, rows)
				if err != nil || len(out) != len(rows) || out[3] != tc.values[n-1] {
					b.Fatal(err)
				}
			}
		})
	}
}
