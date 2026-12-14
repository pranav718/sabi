package encoding

import (
	"sync"

	"github.com/klauspost/compress/zstd"
)

const (
	DefaultMaxDecompressSize = 64 << 20
	maxPooledBufCap          = 4 << 20
)

var (
	zstdOnce sync.Once
	zstdEnc  *zstd.Encoder
	zstdDec  *zstd.Decoder
	zstdErr  error

	bufPool = sync.Pool{
		New: func() any {
			b := make([]byte, 0, 64<<10)
			return &b
		},
	}
)

func GetScratchBuf(minCap int) *[]byte {
	p := bufPool.Get().(*[]byte)
	if cap(*p) < minCap {
		*p = make([]byte, 0, minCap)
	} else {
		*p = (*p)[:0]
	}
	return p
}

func PutScratchBuf(p *[]byte) {
	if p == nil || cap(*p) > maxPooledBufCap {
		return
	}
	*p = (*p)[:0]
	bufPool.Put(p)
}

func initZstd() error {
	zstdOnce.Do(func() {
		zstdEnc, zstdErr = zstd.NewWriter(
			nil,
			zstd.WithEncoderLevel(zstd.SpeedDefault),
			zstd.WithEncoderConcurrency(2),
		)
		if zstdErr != nil {
			return
		}
		zstdDec, zstdErr = zstd.NewReader(
			nil,
			zstd.WithDecoderConcurrency(2),
			zstd.WithDecoderMaxWindow(8<<20),
			zstd.WithDecoderMaxMemory(DefaultMaxDecompressSize),
		)
	})
	return zstdErr
}

func CompressBlock(dst, src []byte) ([]byte, error) {
	if err := initZstd(); err != nil {
		return dst, err
	}
	return zstdEnc.EncodeAll(src, dst), nil
}

func DecompressBlock(dst, src []byte, maxBytes int) ([]byte, error) {
	if err := initZstd(); err != nil {
		return dst, err
	}
	if maxBytes <= 0 {
		maxBytes = DefaultMaxDecompressSize
	}
	origLen := len(dst)
	out, err := zstdDec.DecodeAll(src, dst)
	if err != nil {
		return dst[:origLen], err
	}
	if len(out)-origLen > maxBytes {
		return dst[:origLen], ErrLimitExceeded
	}
	return out, nil
}
