package index

import (
	"encoding/binary"
	"errors"
	"math"

	"github.com/pranav718/sabi/internal/model"
)

const (
	DefaultBloomFPRate = 0.005
	maxBloomBytes      = 32 << 20

	fnvOffset64 uint64 = 14695981039346656037
	fnvPrime64  uint64 = 1099511628211
)

var ErrCorruptBloom = errors.New("index: corrupt bloom filter")

type Bloom struct {
	bits      []byte
	numBits   uint64
	numHashes uint8
}

func NewBloom(expectedItems int, fpRate float64) *Bloom {
	if expectedItems < 1 {
		expectedItems = 1
	}
	if fpRate <= 0 || fpRate >= 1 {
		fpRate = DefaultBloomFPRate
	}

	m := uint64(math.Ceil(-float64(expectedItems) * math.Log(fpRate) / (math.Ln2 * math.Ln2)))
	if m < 64 {
		m = 64
	}
	numBytes := (m + 7) / 8
	if numBytes > maxBloomBytes {
		numBytes = maxBloomBytes
	}
	m = numBytes * 8

	k := math.Round((float64(m) / float64(expectedItems)) * math.Ln2)
	if k < 1 {
		k = 1
	}
	if k > 16 {
		k = 16
	}

	return &Bloom{
		bits:      make([]byte, numBytes),
		numBits:   m,
		numHashes: uint8(k),
	}
}

func (b *Bloom) Add(key []byte) {
	if b == nil || b.numBits == 0 {
		return
	}
	h1, h2 := hashPairBytes(key)
	for i := uint64(0); i < uint64(b.numHashes); i++ {
		idx := (h1 + i*h2) % b.numBits
		b.bits[idx/8] |= 1 << (idx % 8)
	}
}

func (b *Bloom) MayContain(key []byte) bool {
	if b == nil || b.numBits == 0 {
		return false
	}
	h1, h2 := hashPairBytes(key)
	for i := uint64(0); i < uint64(b.numHashes); i++ {
		idx := (h1 + i*h2) % b.numBits
		if b.bits[idx/8]&(1<<(idx%8)) == 0 {
			return false
		}
	}
	return true
}

func (b *Bloom) AddString(s string) {
	if b == nil || b.numBits == 0 {
		return
	}
	h1, h2 := hashPairString(s)
	for i := uint64(0); i < uint64(b.numHashes); i++ {
		idx := (h1 + i*h2) % b.numBits
		b.bits[idx/8] |= 1 << (idx % 8)
	}
}

func (b *Bloom) MayContainString(s string) bool {
	if b == nil || b.numBits == 0 {
		return false
	}
	h1, h2 := hashPairString(s)
	for i := uint64(0); i < uint64(b.numHashes); i++ {
		idx := (h1 + i*h2) % b.numBits
		if b.bits[idx/8]&(1<<(idx%8)) == 0 {
			return false
		}
	}
	return true
}

func (b *Bloom) AddTraceID(id model.TraceID) {
	b.Add(id[:])
}

func (b *Bloom) MayContainTraceID(id model.TraceID) bool {
	return b.MayContain(id[:])
}

func (b *Bloom) MarshalBinary() []byte {
	if b == nil {
		return nil
	}
	out := make([]byte, 5+len(b.bits))
	binary.LittleEndian.PutUint32(out[0:4], uint32(b.numBits))
	out[4] = b.numHashes
	copy(out[5:], b.bits)
	return out
}

func UnmarshalBloom(data []byte) (*Bloom, error) {
	if len(data) < 5 {
		return nil, ErrCorruptBloom
	}
	numBits := uint64(binary.LittleEndian.Uint32(data[0:4]))
	numHashes := data[4]
	if numBits == 0 || numHashes == 0 || numHashes > 32 {
		return nil, ErrCorruptBloom
	}
	numBytes := (numBits + 7) / 8
	if numBytes > maxBloomBytes || len(data) != 5+int(numBytes) {
		return nil, ErrCorruptBloom
	}
	bits := make([]byte, numBytes)
	copy(bits, data[5:])
	return &Bloom{
		bits:      bits,
		numBits:   numBits,
		numHashes: numHashes,
	}, nil
}

func hashPairBytes(data []byte) (uint64, uint64) {
	h1 := fnvOffset64
	h2 := fnvOffset64 ^ 0x9e3779b97f4a7c15
	for _, c := range data {
		h1 ^= uint64(c)
		h1 *= fnvPrime64
		h2 = (h2 * 0x100000001b3) ^ uint64(c)
	}
	h1 = splitmix64(h1)
	h2 = splitmix64(h2) | 1
	return h1, h2
}

func hashPairString(s string) (uint64, uint64) {
	h1 := fnvOffset64
	h2 := fnvOffset64 ^ 0x9e3779b97f4a7c15
	for i := 0; i < len(s); i++ {
		c := uint64(s[i])
		h1 ^= c
		h1 *= fnvPrime64
		h2 = (h2 * 0x100000001b3) ^ c
	}
	h1 = splitmix64(h1)
	h2 = splitmix64(h2) | 1
	return h1, h2
}

func splitmix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}
