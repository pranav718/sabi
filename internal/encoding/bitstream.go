package encoding

import (
	"encoding/binary"
	"errors"
)

const (
	MaxEncodedCount = 1 << 20
	MaxStringLen    = 1 << 20
)

var (
	ErrTruncated       = errors.New("encoding: truncated data")
	ErrCorrupt         = errors.New("encoding: corrupt data")
	ErrLimitExceeded   = errors.New("encoding: limit exceeded")
	ErrInvalidBitCount = errors.New("encoding: invalid bit count")
)

type BitWriter struct {
	buf   []byte
	curr  byte
	count uint8
}

func NewBitWriter(dst []byte) *BitWriter {
	return &BitWriter{buf: dst}
}

func (w *BitWriter) Reset(dst []byte) {
	w.buf = dst
	w.curr = 0
	w.count = 0
}

func (w *BitWriter) WriteBit(bit bool) {
	if bit {
		w.curr |= 1 << (7 - w.count)
	}
	w.count++
	if w.count == 8 {
		w.buf = append(w.buf, w.curr)
		w.curr = 0
		w.count = 0
	}
}

func (w *BitWriter) WriteBits(v uint64, nbits uint8) {
	if nbits >= 64 {
		w.buf = binary.BigEndian.AppendUint64(w.buf, uint64(w.curr)<<56|v>>w.count)
		w.curr = byte(v) << (8 - w.count)
		return
	}
	v &= (uint64(1) << nbits) - 1
	avail := 8 - w.count
	if nbits < avail {
		w.curr |= byte(v) << (avail - nbits)
		w.count += nbits
		return
	}

	nbits -= avail
	w.buf = append(w.buf, w.curr|byte(v>>nbits))
	for nbits >= 8 {
		nbits -= 8
		w.buf = append(w.buf, byte(v>>nbits))
	}
	w.curr = byte(v) << (8 - nbits)
	w.count = nbits
}

func (w *BitWriter) Finish() []byte {
	if w.count > 0 {
		w.buf = append(w.buf, w.curr)
		w.curr = 0
		w.count = 0
	}
	return w.buf
}

type BitReader struct {
	buf     []byte
	bytePos int
	bitPos  uint8
}

func NewBitReader(data []byte) *BitReader {
	return &BitReader{buf: data}
}

func (r *BitReader) RemainingBits() int {
	if r.bytePos >= len(r.buf) {
		return 0
	}
	return (len(r.buf)-r.bytePos)*8 - int(r.bitPos)
}

func (r *BitReader) SeekBit(bitOffset uint64) error {
	bytePos := bitOffset / 8
	bitPos := uint8(bitOffset % 8)
	if bytePos > uint64(len(r.buf)) || (bytePos == uint64(len(r.buf)) && bitPos > 0) {
		return ErrTruncated
	}
	r.bytePos = int(bytePos)
	r.bitPos = bitPos
	return nil
}

func (r *BitReader) ReadBit() (bool, error) {
	if r.bytePos >= len(r.buf) {
		return false, ErrTruncated
	}
	b := (r.buf[r.bytePos] >> (7 - r.bitPos)) & 1
	r.bitPos++
	if r.bitPos == 8 {
		r.bitPos = 0
		r.bytePos++
	}
	return b == 1, nil
}

func (r *BitReader) ReadBits(nbits uint8) (uint64, error) {
	if nbits == 0 {
		return 0, nil
	}
	if nbits > 64 {
		return 0, ErrInvalidBitCount
	}
	if len(r.buf)-r.bytePos >= 9 {
		n := r.bitPos + nbits
		v := binary.BigEndian.Uint64(r.buf[r.bytePos:]) << r.bitPos
		if n > 64 {
			v |= uint64(r.buf[r.bytePos+8]) >> (8 - r.bitPos)
		}
		r.bytePos += int(n / 8)
		r.bitPos = n % 8
		return v >> (64 - nbits), nil
	}
	if int(nbits) > r.RemainingBits() {
		return 0, ErrTruncated
	}
	avail := 8 - r.bitPos
	out := uint64(r.buf[r.bytePos] & (0xff >> r.bitPos))
	if nbits < avail {
		r.bitPos += nbits
		return out >> (avail - nbits), nil
	}

	nbits -= avail
	r.bytePos++
	for nbits >= 8 {
		out = out<<8 | uint64(r.buf[r.bytePos])
		r.bytePos++
		nbits -= 8
	}
	r.bitPos = nbits
	if nbits > 0 {
		out = out<<nbits | uint64(r.buf[r.bytePos]>>(8-nbits))
	}
	return out, nil
}
