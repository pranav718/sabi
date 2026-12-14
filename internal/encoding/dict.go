package encoding

import (
	"encoding/binary"
	"math/bits"
)

func EncodeDict(dst []byte, vals []string) ([]byte, error) {
	if len(vals) > MaxEncodedCount {
		return dst, ErrLimitExceeded
	}
	if len(vals) == 0 {
		dst = binary.LittleEndian.AppendUint32(dst, 0)
		dst = binary.LittleEndian.AppendUint32(dst, 0)
		return dst, nil
	}

	index := make(map[string]uint32, min(len(vals), 64))
	dict := make([]string, 0, min(len(vals), 64))
	ids := make([]uint32, len(vals))

	for i, s := range vals {
		if len(s) > MaxStringLen {
			return dst, ErrLimitExceeded
		}
		id, ok := index[s]
		if !ok {
			id = uint32(len(dict))
			index[s] = id
			dict = append(dict, s)
		}
		ids[i] = id
	}

	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(vals)))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(dict)))

	for _, s := range dict {
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(s)))
		dst = append(dst, s...)
	}

	bitsPerID := uint8(bits.Len32(uint32(len(dict) - 1)))
	if bitsPerID == 0 {
		return dst, nil
	}

	bw := NewBitWriter(dst)
	for _, id := range ids {
		bw.WriteBits(uint64(id), bitsPerID)
	}
	return bw.Finish(), nil
}

func DecodeDict(data []byte) ([]string, error) {
	if len(data) < 8 {
		return nil, ErrTruncated
	}
	rowCount := binary.LittleEndian.Uint32(data[0:4])
	dictSize := binary.LittleEndian.Uint32(data[4:8])

	if rowCount > MaxEncodedCount || dictSize > MaxEncodedCount {
		return nil, ErrLimitExceeded
	}
	if rowCount == 0 {
		if dictSize != 0 {
			return nil, ErrCorrupt
		}
		return nil, nil
	}
	if dictSize == 0 {
		return nil, ErrCorrupt
	}

	pos := 8
	if uint64(dictSize)*4 > uint64(len(data)-pos) {
		return nil, ErrTruncated
	}

	dict := make([]string, dictSize)
	for i := range dict {
		if len(data)-pos < 4 {
			return nil, ErrTruncated
		}
		n := binary.LittleEndian.Uint32(data[pos : pos+4])
		pos += 4
		if n > MaxStringLen {
			return nil, ErrLimitExceeded
		}
		if int(n) > len(data)-pos {
			return nil, ErrTruncated
		}
		if n > 0 {
			dict[i] = string(data[pos : pos+int(n)])
			pos += int(n)
		}
	}

	bitsPerID := uint8(bits.Len32(dictSize - 1))
	if bitsPerID == 0 {
		out := make([]string, rowCount)
		for i := range out {
			out[i] = dict[0]
		}
		return out, nil
	}

	br := NewBitReader(data[pos:])
	if uint64(rowCount)*uint64(bitsPerID) > uint64(br.RemainingBits()) {
		return nil, ErrTruncated
	}

	out := make([]string, rowCount)
	for i := uint32(0); i < rowCount; i++ {
		id, err := br.ReadBits(bitsPerID)
		if err != nil {
			return nil, err
		}
		if id >= uint64(dictSize) {
			return nil, ErrCorrupt
		}
		out[i] = dict[id]
	}
	return out, nil
}

func DecodeDictAt(data []byte, rows []uint32) ([]string, error) {
	if len(data) < 8 {
		return nil, ErrTruncated
	}
	rowCount := binary.LittleEndian.Uint32(data[0:4])
	dictSize := binary.LittleEndian.Uint32(data[4:8])

	if rowCount > MaxEncodedCount || dictSize > MaxEncodedCount {
		return nil, ErrLimitExceeded
	}
	if len(rows) == 0 {
		return nil, nil
	}
	if rowCount == 0 || dictSize == 0 {
		return nil, ErrCorrupt
	}

	pos := 8
	if uint64(dictSize)*4 > uint64(len(data)-pos) {
		return nil, ErrTruncated
	}

	dict := make([]string, dictSize)
	for i := range dict {
		if len(data)-pos < 4 {
			return nil, ErrTruncated
		}
		n := binary.LittleEndian.Uint32(data[pos : pos+4])
		pos += 4
		if n > MaxStringLen {
			return nil, ErrLimitExceeded
		}
		if int(n) > len(data)-pos {
			return nil, ErrTruncated
		}
		if n > 0 {
			dict[i] = string(data[pos : pos+int(n)])
			pos += int(n)
		}
	}

	bitsPerID := uint8(bits.Len32(dictSize - 1))
	out := make([]string, len(rows))
	if bitsPerID == 0 {
		for k, r := range rows {
			if r >= rowCount {
				return nil, ErrCorrupt
			}
			out[k] = dict[0]
		}
		return out, nil
	}

	br := NewBitReader(data[pos:])
	if uint64(rowCount)*uint64(bitsPerID) > uint64(br.RemainingBits()) {
		return nil, ErrTruncated
	}

	for k, r := range rows {
		if r >= rowCount {
			return nil, ErrCorrupt
		}
		if err := br.SeekBit(uint64(r) * uint64(bitsPerID)); err != nil {
			return nil, err
		}
		id, err := br.ReadBits(bitsPerID)
		if err != nil {
			return nil, err
		}
		if id >= uint64(dictSize) {
			return nil, ErrCorrupt
		}
		out[k] = dict[id]
	}
	return out, nil
}
