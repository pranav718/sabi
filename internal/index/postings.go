package index

import (
	"encoding/binary"
	"errors"
	"sort"
	"strings"

	"github.com/RoaringBitmap/roaring/v2"
)

const (
	DefaultMaxFieldCardinality = 4096
	maxPostingsFields          = 1 << 16
	maxPostingsTerms           = 1 << 20
)

var ErrCorruptPostings = errors.New("index: corrupt postings")

var highCardKeys = map[string]struct{}{
	"trace_id":         {},
	"traceid":          {},
	"span_id":          {},
	"spanid":           {},
	"parent_span_id":   {},
	"parentspanid":     {},
	"request_id":       {},
	"requestid":        {},
	"req_id":           {},
	"correlation_id":   {},
	"uuid":             {},
	"x-request-id":     {},
	"x-correlation-id": {},
}

func IsHighCardinalityField(field string) bool {
	norm := NormalizeTerm(field)
	if _, ok := highCardKeys[norm]; ok {
		return true
	}
	trimmed := strings.TrimPrefix(norm, "attr.")
	if _, ok := highCardKeys[trimmed]; ok {
		return true
	}
	return false
}

type PostingsIndex struct {
	rowCount       uint32
	maxCardinality int
	fields         map[string]map[string]*roaring.Bitmap
	dropped        map[string]struct{}
}

func NewPostingsIndex(rowCount uint32, maxCardinality int) *PostingsIndex {
	if maxCardinality <= 0 {
		maxCardinality = DefaultMaxFieldCardinality
	}
	return &PostingsIndex{
		rowCount:       rowCount,
		maxCardinality: maxCardinality,
		fields:         make(map[string]map[string]*roaring.Bitmap),
		dropped:        make(map[string]struct{}),
	}
}

func (p *PostingsIndex) RowCount() uint32 {
	return p.rowCount
}

func (p *PostingsIndex) Add(field, term string, rowID uint32) {
	f := NormalizeTerm(field)
	if f == "" {
		return
	}
	if IsHighCardinalityField(f) {
		p.dropped[f] = struct{}{}
		return
	}
	if _, isDropped := p.dropped[f]; isDropped {
		return
	}

	t := NormalizeTerm(term)
	terms, ok := p.fields[f]
	if !ok {
		terms = make(map[string]*roaring.Bitmap)
		p.fields[f] = terms
	}
	bm, ok := terms[t]
	if !ok {
		if len(terms) >= p.maxCardinality {
			delete(p.fields, f)
			p.dropped[f] = struct{}{}
			return
		}
		bm = roaring.New()
		terms[t] = bm
	}
	bm.Add(rowID)
}

func (p *PostingsIndex) AddRawTerm(field, term string, rowID uint32) {
	f := NormalizeTerm(field)
	if f == "" || term == "" {
		return
	}
	if _, isDropped := p.dropped[f]; isDropped {
		return
	}
	terms, ok := p.fields[f]
	if !ok {
		terms = make(map[string]*roaring.Bitmap)
		p.fields[f] = terms
	}
	bm, ok := terms[term]
	if !ok {
		if len(terms) >= p.maxCardinality {
			delete(p.fields, f)
			p.dropped[f] = struct{}{}
			return
		}
		bm = roaring.New()
		terms[term] = bm
	}
	bm.Add(rowID)
}

func (p *PostingsIndex) IsDropped(field string) bool {
	f := NormalizeTerm(field)
	if IsHighCardinalityField(f) {
		return true
	}
	_, ok := p.dropped[f]
	return ok
}

func (p *PostingsIndex) HasField(field string) bool {
	_, ok := p.fields[NormalizeTerm(field)]
	return ok
}

func (p *PostingsIndex) lookupRef(field, term string) (*roaring.Bitmap, bool) {
	f := NormalizeTerm(field)
	if IsHighCardinalityField(f) {
		return nil, false
	}
	if _, isDropped := p.dropped[f]; isDropped {
		return nil, false
	}
	terms, ok := p.fields[f]
	if !ok {
		return nil, true
	}
	bm, ok := terms[NormalizeTerm(term)]
	if !ok {
		return nil, true
	}
	return bm, true
}

func (p *PostingsIndex) lookupRawRef(field, term string) (*roaring.Bitmap, bool) {
	f := NormalizeTerm(field)
	if _, isDropped := p.dropped[f]; isDropped {
		return nil, false
	}
	terms, ok := p.fields[f]
	if !ok {
		return nil, true
	}
	bm, ok := terms[term]
	if !ok {
		return nil, true
	}
	return bm, true
}

func (p *PostingsIndex) Lookup(field, term string) (*roaring.Bitmap, bool) {
	bm, exact := p.lookupRef(field, term)
	if !exact {
		return nil, false
	}
	if bm == nil {
		return roaring.New(), true
	}
	return bm.Clone(), true
}

func (p *PostingsIndex) LookupRawTerm(field, term string) (*roaring.Bitmap, bool) {
	bm, exact := p.lookupRawRef(field, term)
	if !exact {
		return nil, false
	}
	if bm == nil {
		return roaring.New(), true
	}
	return bm.Clone(), true
}

func And(a, b *roaring.Bitmap) *roaring.Bitmap {
	if a == nil || b == nil {
		return roaring.New()
	}
	return roaring.And(a, b)
}

func Or(a, b *roaring.Bitmap) *roaring.Bitmap {
	if a == nil && b == nil {
		return roaring.New()
	}
	if a == nil {
		return b.Clone()
	}
	if b == nil {
		return a.Clone()
	}
	return roaring.Or(a, b)
}

func AndNot(a, b *roaring.Bitmap) *roaring.Bitmap {
	if a == nil {
		return roaring.New()
	}
	if b == nil {
		return a.Clone()
	}
	return roaring.AndNot(a, b)
}

func Not(universeSize uint32, b *roaring.Bitmap) *roaring.Bitmap {
	u := roaring.New()
	if universeSize > 0 {
		u.AddRange(0, uint64(universeSize))
	}
	if b != nil {
		u.AndNot(b)
	}
	return u
}

func (p *PostingsIndex) MarshalBinary() ([]byte, error) {
	var dst []byte
	dst = binary.LittleEndian.AppendUint32(dst, p.rowCount)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(p.maxCardinality))

	dropped := make([]string, 0, len(p.dropped))
	for f := range p.dropped {
		dropped = append(dropped, f)
	}
	sort.Strings(dropped)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(dropped)))
	for _, f := range dropped {
		dst = appendIdxString(dst, f)
	}

	fieldNames := make([]string, 0, len(p.fields))
	for f := range p.fields {
		fieldNames = append(fieldNames, f)
	}
	sort.Strings(fieldNames)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(fieldNames)))

	for _, f := range fieldNames {
		dst = appendIdxString(dst, f)
		terms := p.fields[f]
		termKeys := make([]string, 0, len(terms))
		for t := range terms {
			termKeys = append(termKeys, t)
		}
		sort.Strings(termKeys)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(termKeys)))
		for _, t := range termKeys {
			dst = appendIdxString(dst, t)
			bm := terms[t]
			bm.RunOptimize()
			raw, err := bm.ToBytes()
			if err != nil {
				return nil, err
			}
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(raw)))
			dst = append(dst, raw...)
		}
	}
	return dst, nil
}

func UnmarshalPostings(data []byte) (*PostingsIndex, error) {
	pos := 0
	readU32 := func() (uint32, error) {
		if len(data)-pos < 4 {
			return 0, ErrCorruptPostings
		}
		v := binary.LittleEndian.Uint32(data[pos : pos+4])
		pos += 4
		return v, nil
	}
	readStr := func() (string, error) {
		n, err := readU32()
		if err != nil || int(n) > len(data)-pos {
			return "", ErrCorruptPostings
		}
		s := string(data[pos : pos+int(n)])
		pos += int(n)
		return s, nil
	}

	rowCount, err := readU32()
	if err != nil {
		return nil, err
	}
	maxCard, err := readU32()
	if err != nil {
		return nil, err
	}
	p := NewPostingsIndex(rowCount, int(maxCard))

	droppedCount, err := readU32()
	if err != nil || droppedCount > maxPostingsFields {
		return nil, ErrCorruptPostings
	}
	for i := uint32(0); i < droppedCount; i++ {
		f, err := readStr()
		if err != nil {
			return nil, err
		}
		p.dropped[f] = struct{}{}
	}

	fieldCount, err := readU32()
	if err != nil || fieldCount > maxPostingsFields {
		return nil, ErrCorruptPostings
	}
	for i := uint32(0); i < fieldCount; i++ {
		f, err := readStr()
		if err != nil {
			return nil, err
		}
		termCount, err := readU32()
		if err != nil || termCount > maxPostingsTerms {
			return nil, ErrCorruptPostings
		}
		terms := make(map[string]*roaring.Bitmap, termCount)
		for j := uint32(0); j < termCount; j++ {
			t, err := readStr()
			if err != nil {
				return nil, err
			}
			bmLen, err := readU32()
			if err != nil || int(bmLen) > len(data)-pos {
				return nil, ErrCorruptPostings
			}
			bm := roaring.New()
			if err := bm.UnmarshalBinary(data[pos : pos+int(bmLen)]); err != nil {
				return nil, ErrCorruptPostings
			}
			pos += int(bmLen)
			terms[t] = bm
		}
		p.fields[f] = terms
	}
	if pos != len(data) {
		return nil, ErrCorruptPostings
	}
	return p, nil
}

func appendIdxString(dst []byte, s string) []byte {
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(s)))
	return append(dst, s...)
}
