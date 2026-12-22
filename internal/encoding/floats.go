package encoding

import (
	"encoding/binary"
	"math"
	"math/bits"
)

func EncodeFloats(dst []byte, vals []float64) ([]byte, error) {
	if len(vals) > MaxEncodedCount {
		return dst, ErrLimitExceeded
	}
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(vals)))
	if len(vals) == 0 {
		return dst, nil
	}

	bw := NewBitWriter(dst)
	prevVal := math.Float64bits(vals[0])
	bw.WriteBits(prevVal, 64)

	prevLeading := uint8(0xFF)
	prevTrailing := uint8(0)

	for i := 1; i < len(vals); i++ {
		curr := math.Float64bits(vals[i])
		xor := curr ^ prevVal
		if xor == 0 {
			bw.WriteBit(false)
			prevVal = curr
			continue
		}

		bw.WriteBit(true)
		leading := uint8(bits.LeadingZeros64(xor))
		trailing := uint8(bits.TrailingZeros64(xor))
		if leading > 31 {
			leading = 31
		}

		if prevLeading != 0xFF && leading >= prevLeading && trailing >= prevTrailing {
			bw.WriteBit(false)
			sigBits := 64 - prevLeading - prevTrailing
			bw.WriteBits(xor>>prevTrailing, sigBits)
		} else {
			bw.WriteBit(true)
			sigBits := 64 - leading - trailing
			bw.WriteBits(uint64(leading), 5)
			bw.WriteBits(uint64(sigBits-1), 6)
			bw.WriteBits(xor>>trailing, sigBits)
			prevLeading = leading
			prevTrailing = trailing
		}
		prevVal = curr
	}

	return bw.Finish(), nil
}

func DecodeFloats(data []byte) ([]float64, error) {
	if len(data) < 4 {
		return nil, ErrTruncated
	}
	count := binary.LittleEndian.Uint32(data[:4])
	if count > MaxEncodedCount {
		return nil, ErrLimitExceeded
	}
	if count == 0 {
		return nil, nil
	}

	br := NewBitReader(data[4:])
	minBits := 64 + int(count-1)
	if br.RemainingBits() < minBits {
		return nil, ErrTruncated
	}

	out := make([]float64, count)
	prevVal, err := br.ReadBits(64)
	if err != nil {
		return nil, err
	}
	out[0] = math.Float64frombits(prevVal)

	prevLeading := uint8(0xFF)
	prevTrailing := uint8(0)

	for i := uint32(1); i < count; i++ {
		bit, err := br.ReadBit()
		if err != nil {
			return nil, err
		}
		if !bit {
			out[i] = math.Float64frombits(prevVal)
			continue
		}

		newBlock, err := br.ReadBit()
		if err != nil {
			return nil, err
		}
		if !newBlock {
			if prevLeading == 0xFF {
				return nil, ErrCorrupt
			}
		} else {
			l, err := br.ReadBits(5)
			if err != nil {
				return nil, err
			}
			s, err := br.ReadBits(6)
			if err != nil {
				return nil, err
			}
			sig := uint8(s) + 1
			if uint8(l)+sig > 64 {
				return nil, ErrCorrupt
			}
			prevLeading = uint8(l)
			prevTrailing = 64 - prevLeading - sig
		}

		sigBits := 64 - prevLeading - prevTrailing
		val, err := br.ReadBits(sigBits)
		if err != nil {
			return nil, err
		}
		prevVal ^= val << prevTrailing
		out[i] = math.Float64frombits(prevVal)
	}

	return out, nil
}

func DecodeFloatsAt(data []byte, rows []uint32) ([]float64, error) {
	if len(data) < 4 {
		return nil, ErrTruncated
	}
	count := binary.LittleEndian.Uint32(data[:4])
	if count > MaxEncodedCount {
		return nil, ErrLimitExceeded
	}
	if len(rows) == 0 {
		return nil, nil
	}
	for i := 1; i < len(rows); i++ {
		if rows[i] < rows[i-1] {
			return nil, ErrCorrupt
		}
	}
	maxRow := rows[len(rows)-1]
	if maxRow >= count {
		return nil, ErrCorrupt
	}

	br := NewBitReader(data[4:])
	minBits := 64 + int(count-1)
	if br.RemainingBits() < minBits {
		return nil, ErrTruncated
	}

	out := make([]float64, len(rows))
	ri := 0

	prevVal, err := br.ReadBits(64)
	if err != nil {
		return nil, err
	}
	for ri < len(rows) && rows[ri] == 0 {
		out[ri] = math.Float64frombits(prevVal)
		ri++
	}
	if ri >= len(rows) {
		return out, nil
	}

	prevLeading := uint8(0xFF)
	prevTrailing := uint8(0)

	for i := uint32(1); i <= maxRow; i++ {
		bit, err := br.ReadBit()
		if err != nil {
			return nil, err
		}
		if bit {
			newBlock, err := br.ReadBit()
			if err != nil {
				return nil, err
			}
			if !newBlock {
				if prevLeading == 0xFF {
					return nil, ErrCorrupt
				}
			} else {
				l, err := br.ReadBits(5)
				if err != nil {
					return nil, err
				}
				s, err := br.ReadBits(6)
				if err != nil {
					return nil, err
				}
				sig := uint8(s) + 1
				if uint8(l)+sig > 64 {
					return nil, ErrCorrupt
				}
				prevLeading = uint8(l)
				prevTrailing = 64 - prevLeading - sig
			}

			sigBits := 64 - prevLeading - prevTrailing
			val, err := br.ReadBits(sigBits)
			if err != nil {
				return nil, err
			}
			prevVal ^= val << prevTrailing
		}

		for ri < len(rows) && rows[ri] == i {
			out[ri] = math.Float64frombits(prevVal)
			ri++
		}
	}

	return out, nil
}
