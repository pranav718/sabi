package storage

import (
	"encoding/binary"
	"fmt"

	"github.com/pranav718/sabi/internal/encoding"
	"github.com/pranav718/sabi/internal/model"
)

func encodeSpanEventsColumn(dst []byte, spans []model.Span) ([]byte, error) {
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(spans)))
	var total uint32
	for i := range spans {
		c := uint32(len(spans[i].Events))
		dst = binary.LittleEndian.AppendUint32(dst, c)
		total += c
	}
	dst = binary.LittleEndian.AppendUint32(dst, total)
	if total == 0 {
		return dst, nil
	}

	ts := make([]int64, 0, total)
	names := make([]string, 0, total)
	attrs := make([][]model.Attribute, 0, total)
	for i := range spans {
		for j := range spans[i].Events {
			ev := &spans[i].Events[j]
			ts = append(ts, ev.Timestamp)
			names = append(names, ev.Name)
			attrs = append(attrs, ev.Attributes)
		}
	}

	encTS, err := encoding.EncodeTimestamps(nil, ts)
	if err != nil {
		return dst, err
	}
	encNames, err := encoding.EncodeDict(nil, names)
	if err != nil {
		return dst, err
	}
	encAttrs, err := encodeAttrColumn(nil, attrs)
	if err != nil {
		return dst, err
	}

	dst = appendLenPrefixed(dst, encTS)
	dst = appendLenPrefixed(dst, encNames)
	dst = appendLenPrefixed(dst, encAttrs)
	return dst, nil
}

func encodeSpanLinksColumn(dst []byte, spans []model.Span) ([]byte, error) {
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(spans)))
	var total uint32
	for i := range spans {
		c := uint32(len(spans[i].Links))
		dst = binary.LittleEndian.AppendUint32(dst, c)
		total += c
	}
	dst = binary.LittleEndian.AppendUint32(dst, total)
	if total == 0 {
		return dst, nil
	}

	traceIDs := make([]byte, int(total)*16)
	spanIDs := make([]byte, int(total)*8)
	states := make([]string, 0, total)
	attrs := make([][]model.Attribute, 0, total)
	idx := 0
	for i := range spans {
		for j := range spans[i].Links {
			lk := &spans[i].Links[j]
			copy(traceIDs[idx*16:(idx+1)*16], lk.TraceID[:])
			copy(spanIDs[idx*8:(idx+1)*8], lk.SpanID[:])
			states = append(states, lk.TraceState)
			attrs = append(attrs, lk.Attributes)
			idx++
		}
	}

	encStates, err := encoding.EncodeDict(nil, states)
	if err != nil {
		return dst, err
	}
	encAttrs, err := encodeAttrColumn(nil, attrs)
	if err != nil {
		return dst, err
	}

	dst = appendLenPrefixed(dst, traceIDs)
	dst = appendLenPrefixed(dst, spanIDs)
	dst = appendLenPrefixed(dst, encStates)
	dst = appendLenPrefixed(dst, encAttrs)
	return dst, nil
}

type extraSpanReader struct {
	data []byte
	pos  int
}

func (r *extraSpanReader) readU32(label string) (uint32, error) {
	if len(r.data)-r.pos < 4 {
		return 0, fmt.Errorf("%w: truncated %s column", ErrCorruptSegment, label)
	}
	v := binary.LittleEndian.Uint32(r.data[r.pos : r.pos+4])
	r.pos += 4
	return v, nil
}

func (r *extraSpanReader) readSlice(label string) ([]byte, error) {
	n, err := r.readU32(label)
	if err != nil {
		return nil, err
	}
	if int(n) > len(r.data)-r.pos {
		return nil, fmt.Errorf("%w: truncated %s slice", ErrCorruptSegment, label)
	}
	s := r.data[r.pos : r.pos+int(n)]
	r.pos += int(n)
	return s, nil
}

type extraSpanRange struct {
	outIdx int
	offset int
	count  int
	start  uint32
}

func selectExtraRows(r *extraSpanReader, label string, expectedRows int, rows []uint32) (
	outLen int,
	selected []extraSpanRange,
	totalSelected int,
	totalItems uint32,
	err error,
) {
	rowCount, err := r.readU32(label)
	if err != nil {
		return 0, nil, 0, 0, err
	}
	if int(rowCount) != expectedRows {
		return 0, nil, 0, 0, fmt.Errorf("%w: %s row count %d != %d", ErrCorruptSegment, label, rowCount, expectedRows)
	}

	if rows == nil {
		outLen = expectedRows
	} else {
		outLen = len(rows)
	}

	ri := 0
	var sumCounts uint64
	for row := uint32(0); row < rowCount; row++ {
		c, err := r.readU32(label)
		if err != nil {
			return 0, nil, 0, 0, err
		}
		if rows == nil {
			if c > 0 {
				selected = append(selected, extraSpanRange{outIdx: int(row), offset: totalSelected, count: int(c), start: uint32(sumCounts)})
				totalSelected += int(c)
			}
		} else {
			sharedStart := -1
			for ri < len(rows) && rows[ri] == row {
				if c > 0 {
					if sharedStart < 0 {
						sharedStart = totalSelected
						totalSelected += int(c)
					}
					selected = append(selected, extraSpanRange{outIdx: ri, offset: sharedStart, count: int(c), start: uint32(sumCounts)})
				}
				ri++
			}
		}
		sumCounts += uint64(c)
	}
	if rows != nil && ri != len(rows) {
		return 0, nil, 0, 0, fmt.Errorf("%w: %s invalid row selection", ErrCorruptSegment, label)
	}

	totalItems, err = r.readU32(label)
	if err != nil {
		return 0, nil, 0, 0, err
	}
	if uint64(totalItems) != sumCounts {
		return 0, nil, 0, 0, fmt.Errorf("%w: %s total count mismatch", ErrCorruptSegment, label)
	}
	return outLen, selected, totalSelected, totalItems, nil
}

func buildSelectedItemRows(selected []extraSpanRange, totalSelected int) []uint32 {
	itemRows := make([]uint32, 0, totalSelected)
	prevOffset := -1
	for _, sr := range selected {
		if sr.offset == prevOffset {
			continue
		}
		prevOffset = sr.offset
		for j := 0; j < sr.count; j++ {
			itemRows = append(itemRows, sr.start+uint32(j))
		}
	}
	return itemRows
}

func decodeSpanEventsColumn(data []byte, expectedRows int, rows []uint32) ([][]model.SpanEvent, error) {
	r := extraSpanReader{data: data}
	outLen, selected, totalSelected, totalEvents, err := selectExtraRows(&r, "span events", expectedRows, rows)
	if err != nil {
		return nil, err
	}
	out := make([][]model.SpanEvent, outLen)
	if totalEvents == 0 || len(selected) == 0 {
		return out, nil
	}

	encTS, err := r.readSlice("span events")
	if err != nil {
		return nil, err
	}
	encNames, err := r.readSlice("span events")
	if err != nil {
		return nil, err
	}
	encAttrs, err := r.readSlice("span events")
	if err != nil {
		return nil, err
	}
	if totalEvents > encoding.MaxEncodedCount || uint64(totalSelected) > uint64(totalEvents) || uint64(totalEvents)*4 > uint64(len(encAttrs)) {
		return nil, fmt.Errorf("%w: span events count exceeds payload", ErrCorruptSegment)
	}

	itemRows := buildSelectedItemRows(selected, totalSelected)
	ts, err := encoding.DecodeTimestampsAt(encTS, itemRows)
	if err != nil || len(ts) != len(itemRows) {
		return nil, fmt.Errorf("%w: bad span event timestamps", ErrCorruptSegment)
	}
	names, err := encoding.DecodeDictAt(encNames, itemRows)
	if err != nil || len(names) != len(itemRows) {
		return nil, fmt.Errorf("%w: bad span event names", ErrCorruptSegment)
	}
	attrs, err := decodeAttrColumnSelected(encAttrs, int(totalEvents), itemRows)
	if err != nil {
		return nil, err
	}

	flat := make([]model.SpanEvent, len(itemRows))
	for i := range itemRows {
		flat[i] = model.SpanEvent{
			Name:       names[i],
			Timestamp:  ts[i],
			Attributes: attrs[i],
		}
	}
	for _, sr := range selected {
		out[sr.outIdx] = flat[sr.offset : sr.offset+sr.count : sr.offset+sr.count]
	}
	return out, nil
}

func decodeSpanLinksColumn(data []byte, expectedRows int, rows []uint32) ([][]model.SpanLink, error) {
	r := extraSpanReader{data: data}
	outLen, selected, totalSelected, totalLinks, err := selectExtraRows(&r, "span links", expectedRows, rows)
	if err != nil {
		return nil, err
	}
	out := make([][]model.SpanLink, outLen)
	if totalLinks == 0 || len(selected) == 0 {
		return out, nil
	}

	traceIDs, err := r.readSlice("span links")
	if err != nil {
		return nil, err
	}
	if len(traceIDs) != int(totalLinks)*16 {
		return nil, fmt.Errorf("%w: bad span link trace ids", ErrCorruptSegment)
	}
	spanIDs, err := r.readSlice("span links")
	if err != nil {
		return nil, err
	}
	if len(spanIDs) != int(totalLinks)*8 {
		return nil, fmt.Errorf("%w: bad span link span ids", ErrCorruptSegment)
	}
	encStates, err := r.readSlice("span links")
	if err != nil {
		return nil, err
	}
	encAttrs, err := r.readSlice("span links")
	if err != nil {
		return nil, err
	}
	if totalLinks > encoding.MaxEncodedCount || uint64(totalSelected) > uint64(totalLinks) || uint64(totalLinks)*4 > uint64(len(encAttrs)) {
		return nil, fmt.Errorf("%w: span links count exceeds payload", ErrCorruptSegment)
	}

	itemRows := buildSelectedItemRows(selected, totalSelected)
	states, err := encoding.DecodeDictAt(encStates, itemRows)
	if err != nil || len(states) != len(itemRows) {
		return nil, fmt.Errorf("%w: bad span link trace states", ErrCorruptSegment)
	}
	attrs, err := decodeAttrColumnSelected(encAttrs, int(totalLinks), itemRows)
	if err != nil {
		return nil, err
	}

	flat := make([]model.SpanLink, len(itemRows))
	for i, row := range itemRows {
		idx := int(row)
		copy(flat[i].TraceID[:], traceIDs[idx*16:(idx+1)*16])
		copy(flat[i].SpanID[:], spanIDs[idx*8:(idx+1)*8])
		flat[i].TraceState = states[i]
		flat[i].Attributes = attrs[i]
	}
	for _, sr := range selected {
		out[sr.outIdx] = flat[sr.offset : sr.offset+sr.count : sr.offset+sr.count]
	}
	return out, nil
}

func readSpanExtras(meta *SegmentMeta, suffix string, read func(string) ([]byte, error), out []model.Span, n int, rows []uint32) error {
	if _, ok := meta.Blocks[colSpanEvents+suffix]; ok {
		raw, err := read(colSpanEvents)
		if err != nil {
			return err
		}
		events, err := decodeSpanEventsColumn(raw, n, rows)
		if err != nil {
			return err
		}
		for i := range out {
			out[i].Events = events[i]
		}
	} else {
		for i := range out {
			out[i].Events = nil
		}
	}
	if _, ok := meta.Blocks[colSpanLinks+suffix]; ok {
		raw, err := read(colSpanLinks)
		if err != nil {
			return err
		}
		links, err := decodeSpanLinksColumn(raw, n, rows)
		if err != nil {
			return err
		}
		for i := range out {
			out[i].Links = links[i]
		}
	} else {
		for i := range out {
			out[i].Links = nil
		}
	}
	return nil
}
