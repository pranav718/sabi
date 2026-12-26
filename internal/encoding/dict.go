package encoding

import (
	"encoding/binary"
	"math/bits"
	"slices"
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

	first := vals[0]
	if len(first) > MaxStringLen {
		return dst, ErrLimitExceeded
	}
	same := true
	for _, v := range vals[1:] {
		if v != first {
			same = false
			break
		}
	}
	original := dst
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(vals)))
	if same {
		dst = binary.LittleEndian.AppendUint32(dst, 1)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(first)))
		return append(dst, first...), nil
	}

	sizePos := len(dst)
	dst = binary.LittleEndian.AppendUint32(dst, 0)
	index := make(map[string]uint32, min(len(vals), 64))
	ids := make([]uint32, len(vals))
	for i, s := range vals {
		if len(s) > MaxStringLen {
			return original, ErrLimitExceeded
		}
		id, ok := index[s]
		if !ok {
			id = uint32(len(index))
			index[s] = id
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(s)))
			dst = append(dst, s...)
		}
		ids[i] = id
	}
	binary.LittleEndian.PutUint32(dst[sizePos:], uint32(len(index)))
	bitsPerID := uint8(bits.Len32(uint32(len(index) - 1)))
	bw := NewBitWriter(dst)
	for _, id := range ids {
		bw.WriteBits(uint64(id), bitsPerID)
	}
	return bw.Finish(), nil
}

func DecodeDict(data []byte) ([]string, error) {
	return decodeDict(data, -1, "")
}

// DecodeDictIfPresent checks the column length and returns all rows, or nil
// when a nonempty filter is absent. Even a miss validates the packed IDs.
func DecodeDictIfPresent(data []byte, rows int, filter string) ([]string, error) {
	values, err := decodeDict(data, rows, filter)
	// An entry in the dictionary need not be referenced by a row.
	if err == nil && filter != "" && !slices.Contains(values, filter) {
		return nil, nil
	}
	return values, err
}

func decodeDict(data []byte, rows int, filter string) ([]string, error) {
	if len(data) < 8 {
		return nil, ErrTruncated
	}
	rowCount := binary.LittleEndian.Uint32(data[0:4])
	dictSize := binary.LittleEndian.Uint32(data[4:8])

	if rowCount > MaxEncodedCount || dictSize > MaxEncodedCount {
		return nil, ErrLimitExceeded
	}
	if rows >= 0 && int(rowCount) != rows {
		return nil, ErrCorrupt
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
	br := NewBitReader(data[pos:])
	if uint64(rowCount)*uint64(bitsPerID) > uint64(br.RemainingBits()) {
		return nil, ErrTruncated
	}
	if filter != "" && !slices.Contains(dict, filter) {
		// Every bit pattern is valid for power-of-two dictionary sizes.
		if dictSize&(dictSize-1) != 0 {
			for range rowCount {
				id, err := br.ReadBits(bitsPerID)
				if err != nil {
					return nil, err
				}
				if id >= uint64(dictSize) {
					return nil, ErrCorrupt
				}
			}
		}
		return nil, nil
	}
	if bitsPerID == 0 {
		out := make([]string, rowCount)
		for i := range out {
			out[i] = dict[0]
		}
		return out, nil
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

	if dictSize == 1 {
		n := binary.LittleEndian.Uint32(data[pos:])
		if n > MaxStringLen {
			return nil, ErrLimitExceeded
		}
		if int(n) > len(data)-pos-4 {
			return nil, ErrTruncated
		}
		value := string(data[pos+4 : pos+4+int(n)])
		out := make([]string, len(rows))
		for k, r := range rows {
			if r >= rowCount {
				return nil, ErrCorrupt
			}
			out[k] = value
		}
		return out, nil
	}

	var dict []string
	var offsets []int
	if len(rows) < int(dictSize)/2 {
		offsets = make([]int, dictSize)
	} else {
		dict = make([]string, dictSize)
	}
	for i := range dictSize {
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
		if offsets != nil {
			offsets[i] = pos
		} else {
			dict[i] = string(data[pos : pos+int(n)])
		}
		pos += int(n)
	}

	bitsPerID := uint8(bits.Len32(dictSize - 1))
	out := make([]string, len(rows))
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
		if offsets == nil {
			out[k] = dict[id]
			continue
		}
		start := offsets[id]
		if start < 0 {
			out[k] = out[^start]
			continue
		}
		n := int(binary.LittleEndian.Uint32(data[start-4 : start]))
		out[k] = string(data[start : start+n])
		offsets[id] = ^k
	}
	return out, nil
}
