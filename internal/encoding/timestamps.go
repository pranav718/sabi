package encoding

import "encoding/binary"

const (
	dodBias7  int64 = 63
	dodBias9  int64 = 255
	dodBias12 int64 = 2047
	dodBias20 int64 = (1 << 19) - 1
)

func EncodeTimestamps(dst []byte, ts []int64) ([]byte, error) {
	if len(ts) > MaxEncodedCount {
		return dst, ErrLimitExceeded
	}
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(ts)))
	if len(ts) == 0 {
		return dst, nil
	}

	bw := NewBitWriter(dst)
	bw.WriteBits(uint64(ts[0]), 64)
	if len(ts) == 1 {
		return bw.Finish(), nil
	}

	prevDelta := uint64(ts[1]) - uint64(ts[0])
	bw.WriteBits(prevDelta, 64)

	for i := 2; i < len(ts); i++ {
		delta := uint64(ts[i]) - uint64(ts[i-1])
		dod := int64(delta - prevDelta)

		switch {
		case dod == 0:
			bw.WriteBit(false)
		case dod >= -dodBias7 && dod <= dodBias7+1:
			bw.WriteBits(0b10, 2)
			bw.WriteBits(uint64(dod+dodBias7), 7)
		case dod >= -dodBias9 && dod <= dodBias9+1:
			bw.WriteBits(0b110, 3)
			bw.WriteBits(uint64(dod+dodBias9), 9)
		case dod >= -dodBias12 && dod <= dodBias12+1:
			bw.WriteBits(0b1110, 4)
			bw.WriteBits(uint64(dod+dodBias12), 12)
		case dod >= -dodBias20 && dod <= dodBias20+1:
			bw.WriteBits(0b11110, 5)
			bw.WriteBits(uint64(dod+dodBias20), 20)
		default:
			bw.WriteBits(0b11111, 5)
			bw.WriteBits(uint64(dod), 64)
		}
		prevDelta = delta
	}

	return bw.Finish(), nil
}

func DecodeTimestamps(data []byte) ([]int64, error) {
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
	minBits := 64
	if count >= 2 {
		minBits = 128 + int(count-2)
	}
	if br.RemainingBits() < minBits {
		return nil, ErrTruncated
	}

	out := make([]int64, count)
	t0, err := br.ReadBits(64)
	if err != nil {
		return nil, err
	}
	out[0] = int64(t0)
	if count == 1 {
		return out, nil
	}

	prevDelta, err := br.ReadBits(64)
	if err != nil {
		return nil, err
	}
	prevTS := t0 + prevDelta
	out[1] = int64(prevTS)

	for i := uint32(2); i < count; i++ {
		var dod int64
		bit, err := br.ReadBit()
		if err != nil {
			return nil, err
		}
		if bit {
			bit, err = br.ReadBit()
			if err != nil {
				return nil, err
			}
			if !bit {
				v, err := br.ReadBits(7)
				if err != nil {
					return nil, err
				}
				dod = int64(v) - dodBias7
			} else {
				bit, err = br.ReadBit()
				if err != nil {
					return nil, err
				}
				if !bit {
					v, err := br.ReadBits(9)
					if err != nil {
						return nil, err
					}
					dod = int64(v) - dodBias9
				} else {
					bit, err = br.ReadBit()
					if err != nil {
						return nil, err
					}
					if !bit {
						v, err := br.ReadBits(12)
						if err != nil {
							return nil, err
						}
						dod = int64(v) - dodBias12
					} else {
						bit, err = br.ReadBit()
						if err != nil {
							return nil, err
						}
						if !bit {
							v, err := br.ReadBits(20)
							if err != nil {
								return nil, err
							}
							dod = int64(v) - dodBias20
						} else {
							v, err := br.ReadBits(64)
							if err != nil {
								return nil, err
							}
							dod = int64(v)
						}
					}
				}
			}
		}

		delta := prevDelta + uint64(dod)
		prevTS += delta
		out[i] = int64(prevTS)
		prevDelta = delta
	}

	return out, nil
}

func DecodeTimestampsAt(data []byte, rows []uint32) ([]int64, error) {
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
	maxRow := rows[len(rows)-1]
	if maxRow >= count {
		return nil, ErrCorrupt
	}

	br := NewBitReader(data[4:])
	minBits := 64
	if count >= 2 {
		minBits = 128 + int(count-2)
	}
	if br.RemainingBits() < minBits {
		return nil, ErrTruncated
	}

	out := make([]int64, len(rows))
	ri := 0

	t0, err := br.ReadBits(64)
	if err != nil {
		return nil, err
	}
	for ri < len(rows) && rows[ri] == 0 {
		out[ri] = int64(t0)
		ri++
	}
	if ri >= len(rows) {
		return out, nil
	}

	prevDelta, err := br.ReadBits(64)
	if err != nil {
		return nil, err
	}
	prevTS := t0 + prevDelta
	for ri < len(rows) && rows[ri] == 1 {
		out[ri] = int64(prevTS)
		ri++
	}
	if ri >= len(rows) {
		return out, nil
	}

	for i := uint32(2); i <= maxRow; i++ {
		var dod int64
		bit, err := br.ReadBit()
		if err != nil {
			return nil, err
		}
		if bit {
			bit, err = br.ReadBit()
			if err != nil {
				return nil, err
			}
			if !bit {
				v, err := br.ReadBits(7)
				if err != nil {
					return nil, err
				}
				dod = int64(v) - dodBias7
			} else {
				bit, err = br.ReadBit()
				if err != nil {
					return nil, err
				}
				if !bit {
					v, err := br.ReadBits(9)
					if err != nil {
						return nil, err
					}
					dod = int64(v) - dodBias9
				} else {
					bit, err = br.ReadBit()
					if err != nil {
						return nil, err
					}
					if !bit {
						v, err := br.ReadBits(12)
						if err != nil {
							return nil, err
						}
						dod = int64(v) - dodBias12
					} else {
						bit, err = br.ReadBit()
						if err != nil {
							return nil, err
						}
						if !bit {
							v, err := br.ReadBits(20)
							if err != nil {
								return nil, err
							}
							dod = int64(v) - dodBias20
						} else {
							v, err := br.ReadBits(64)
							if err != nil {
								return nil, err
							}
							dod = int64(v)
						}
					}
				}
			}
		}

		delta := prevDelta + uint64(dod)
		prevTS += delta
		prevDelta = delta
		for ri < len(rows) && rows[ri] == i {
			out[ri] = int64(prevTS)
			ri++
		}
	}

	return out, nil
}
