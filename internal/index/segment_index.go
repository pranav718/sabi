package index

import (
	"encoding/binary"
	"errors"
	"strconv"
	"strings"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/pranav718/sabi/internal/model"
)

const segmentIndexVersion byte = 1

var ErrCorruptIndex = errors.New("index: corrupt segment index")

type ExprKind uint8

const (
	ExprEq ExprKind = iota + 1
	ExprContains
	ExprAnd
	ExprOr
	ExprNot
)

type Expr struct {
	Kind     ExprKind
	Field    string
	Value    string
	Children []Expr
}

func Eq(field, value string) Expr {
	return Expr{Kind: ExprEq, Field: field, Value: value}
}

func Contains(field, text string) Expr {
	return Expr{Kind: ExprContains, Field: field, Value: text}
}

func AndExpr(children ...Expr) Expr {
	return Expr{Kind: ExprAnd, Children: children}
}

func OrExpr(children ...Expr) Expr {
	return Expr{Kind: ExprOr, Children: children}
}

func NotExpr(child Expr) Expr {
	return Expr{Kind: ExprNot, Children: []Expr{child}}
}

type SegmentIndex struct {
	MinTime            int64
	MaxTime            int64
	RowCount           uint32
	GranuleRows        uint32
	TraceBloom         *Bloom
	HighCardBloom      *Bloom
	GranuleTraceBlooms []*Bloom
	Postings           *PostingsIndex
}

type segmentIndexBuilder struct {
	idx         *SegmentIndex
	fields      attributeFields
	granuleRows uint32
	rows        uint32
}

func newSegmentIndexBuilder(expectedRows, maxCardinality int, granuleRows uint32) segmentIndexBuilder {
	return segmentIndexBuilder{
		idx: &SegmentIndex{
			GranuleRows:   granuleRows,
			TraceBloom:    NewBloom(max(expectedRows, 1), DefaultBloomFPRate),
			HighCardBloom: NewBloom(max(expectedRows, 1), DefaultBloomFPRate),
			Postings:      NewPostingsIndex(uint32(max(expectedRows, 0)), maxCardinality),
		},
		fields:      make(attributeFields),
		granuleRows: granuleRows,
	}
}

func (b *segmentIndexBuilder) granuleBloom(n int) *Bloom {
	if b.granuleRows == 0 {
		return nil
	}
	bloom := NewBloom(n, DefaultBloomFPRate)
	b.idx.GranuleTraceBlooms = append(b.idx.GranuleTraceBlooms, bloom)
	return bloom
}

type SpanIndexBuilder struct{ segmentIndexBuilder }

func NewSpanIndexBuilder(expectedRows, maxCardinality int, granuleRows uint32) *SpanIndexBuilder {
	return &SpanIndexBuilder{newSegmentIndexBuilder(expectedRows, maxCardinality, granuleRows)}
}

func (b *SpanIndexBuilder) AddGranule(spans []model.Span) {
	if len(spans) == 0 {
		return
	}
	gBloom := b.granuleBloom(len(spans))
	for i := range spans {
		s := &spans[i]
		rowID := b.rows
		if rowID == 0 {
			b.idx.MinTime = s.StartTime
			b.idx.MaxTime = s.StartTime
		} else {
			if s.StartTime < b.idx.MinTime {
				b.idx.MinTime = s.StartTime
			}
			if s.StartTime > b.idx.MaxTime {
				b.idx.MaxTime = s.StartTime
			}
		}
		if s.EndTime > b.idx.MaxTime {
			b.idx.MaxTime = s.EndTime
		}

		if !s.TraceID.IsZero() {
			b.idx.TraceBloom.AddTraceID(s.TraceID)
			if gBloom != nil {
				gBloom.AddTraceID(s.TraceID)
			}
		}

		b.idx.Postings.addValue("service", s.ServiceName, rowID)
		b.idx.Postings.addValue("name", s.Name, rowID)
		b.idx.Postings.addValue("status", s.Status.String(), rowID)
		b.idx.Postings.addValue("kind", s.Kind.String(), rowID)

		b.idx.addTokens("tok.name", s.Name, rowID)
		b.idx.addTokens("tok.status_msg", s.StatusMsg, rowID)
		b.fields.add(b.idx, s.Attributes, rowID)
		b.rows++
	}
}

func (b *segmentIndexBuilder) Finish() *SegmentIndex {
	b.idx.RowCount = b.rows
	b.idx.Postings.SetRowCount(b.rows)
	clear(b.fields)
	return b.idx
}

func BuildSpanIndex(spans []model.Span, maxCardinality int) *SegmentIndex {
	return BuildSpanIndexWithGranules(spans, maxCardinality, 0)
}

func BuildSpanIndexWithGranules(spans []model.Span, maxCardinality int, granuleRows uint32) *SegmentIndex {
	b := NewSpanIndexBuilder(len(spans), maxCardinality, granuleRows)
	if len(spans) == 0 {
		return b.Finish()
	}
	if granuleRows == 0 {
		b.AddGranule(spans)
		return b.Finish()
	}
	step := int(granuleRows)
	for start := 0; start < len(spans); start += step {
		b.AddGranule(spans[start:min(start+step, len(spans))])
	}
	return b.Finish()
}

type LogIndexBuilder struct{ segmentIndexBuilder }

func NewLogIndexBuilder(expectedRows, maxCardinality int, granuleRows uint32) *LogIndexBuilder {
	return &LogIndexBuilder{newSegmentIndexBuilder(expectedRows, maxCardinality, granuleRows)}
}

func BuildLogIndex(logs []model.LogRecord, maxCardinality int) *SegmentIndex {
	b := NewLogIndexBuilder(len(logs), maxCardinality, 0)
	b.AddGranule(logs)
	return b.Finish()
}

func (b *LogIndexBuilder) AddGranule(logs []model.LogRecord) {
	if len(logs) == 0 {
		return
	}
	idx := b.idx
	gBloom := b.granuleBloom(len(logs))
	for i := range logs {
		l := &logs[i]
		rowID := b.rows
		b.rows++

		ts := l.Timestamp
		if ts == 0 {
			ts = l.ObservedTime
		}
		if rowID == 0 {
			idx.MinTime, idx.MaxTime = ts, ts
		} else {
			if ts < idx.MinTime {
				idx.MinTime = ts
			}
			if ts > idx.MaxTime {
				idx.MaxTime = ts
			}
		}

		if !l.TraceID.IsZero() {
			idx.TraceBloom.AddTraceID(l.TraceID)
			if gBloom != nil {
				gBloom.AddTraceID(l.TraceID)
			}
		}

		idx.Postings.addValue("service", l.ServiceName, rowID)
		idx.Postings.addValue("severity", l.Severity.String(), rowID)

		idx.addTokens("tok.body", l.Body, rowID)
		b.fields.add(idx, l.Attributes, rowID)
	}
}

func (idx *SegmentIndex) addTokens(field, text string, row uint32) {
	if text == "" {
		return
	}
	if _, dropped := idx.Postings.dropped[field]; dropped {
		return
	}
	var scratch [16]string
	for _, tok := range tokenize(text, scratch[:]) {
		if idx.Postings.insert(field, tok, row) == nil {
			return
		}
	}
}

const (
	maxCachedAttrFields    = 64
	maxCachedAttrStringLen = 128
)

type attributeField struct {
	name       string
	highCard   bool
	lastString string
	lastInt    int64
	lastType   model.AttrType
	lastBitmap *roaring.Bitmap
}

type attributeFields map[string]*attributeField

func (fields attributeFields) add(idx *SegmentIndex, attrs []model.Attribute, row uint32) {
	for i := range attrs {
		a := &attrs[i]
		f, ok := fields[a.Key]
		if !ok {
			name := "attr." + NormalizeTerm(a.Key)
			entry := attributeField{name: name, highCard: isHighCardinalityField(name)}
			if len(fields) < maxCachedAttrFields {
				f = new(attributeField)
				*f = entry
				fields[a.Key] = f
			} else {
				f = &entry
			}
		}
		field := f.name
		if f.highCard {
			idx.HighCardBloom.AddString(field + "\x00" + NormalizeTerm(AttrValueString(*a)))
			idx.Postings.dropped[field] = struct{}{}
			continue
		}
		if _, dropped := idx.Postings.dropped[field]; dropped {
			f.lastBitmap = nil
			f.lastString = ""
			continue
		}
		// A differently cased key can drop the same normalized field.
		// Only reuse a bitmap after checking the shared drop state.
		if f.lastBitmap != nil && a.Type == f.lastType &&
			(a.Type == model.AttrString && a.StrVal == f.lastString ||
				a.Type == model.AttrInt && a.IntVal == f.lastInt) {
			f.lastBitmap.Add(row)
			continue
		}
		bm := idx.Postings.insert(field, NormalizeTerm(AttrValueString(*a)), row)
		if bm == nil {
			f.lastBitmap = nil
			f.lastString = ""
		} else if a.Type == model.AttrInt {
			f.lastBitmap = bm
			f.lastType = model.AttrInt
			f.lastInt = a.IntVal
			f.lastString = ""
		} else if a.Type == model.AttrString && len(a.StrVal) <= maxCachedAttrStringLen {
			f.lastBitmap = bm
			f.lastType = model.AttrString
			f.lastString = a.StrVal
		}
	}
}

func (idx *SegmentIndex) OverlapsTimeRange(minTime, maxTime int64) bool {
	if idx == nil || idx.RowCount == 0 {
		return false
	}
	if minTime != 0 && idx.MaxTime < minTime {
		return false
	}
	if maxTime != 0 && idx.MinTime > maxTime {
		return false
	}
	return true
}

func (idx *SegmentIndex) MayContainTraceID(id model.TraceID) bool {
	if idx == nil || idx.TraceBloom == nil {
		return true
	}
	return idx.TraceBloom.MayContainTraceID(id)
}

func (idx *SegmentIndex) MayContainTraceIDInGranule(granule int, id model.TraceID) bool {
	if idx == nil || granule < 0 || granule >= len(idx.GranuleTraceBlooms) {
		return true
	}
	b := idx.GranuleTraceBlooms[granule]
	if b == nil {
		return true
	}
	return b.MayContainTraceID(id)
}

func (idx *SegmentIndex) allRows() *roaring.Bitmap {
	u := roaring.New()
	if idx.RowCount > 0 {
		u.AddRange(0, uint64(idx.RowCount))
	}
	return u
}

func (idx *SegmentIndex) Eval(expr Expr) (*roaring.Bitmap, bool) {
	bm, exact, owned := idx.evalRef(expr)
	if bm == nil {
		return roaring.New(), exact
	}
	if !owned {
		return bm.Clone(), exact
	}
	return bm, exact
}

func (idx *SegmentIndex) EvalRows(expr Expr) ([]uint32, bool) {
	bm, exact, _ := idx.evalRef(expr)
	if bm == nil || bm.IsEmpty() {
		return nil, exact
	}
	return bm.ToArray(), exact
}

func intersectPostings(bms []*roaring.Bitmap) *roaring.Bitmap {
	if len(bms) > 2 {
		smallest := 0
		size := bms[0].GetCardinality()
		for i := 1; i < len(bms); i++ {
			if n := bms[i].GetCardinality(); n < size {
				smallest, size = i, n
			}
		}
		bms[0], bms[smallest] = bms[smallest], bms[0]
	}
	return roaring.FastAnd(bms...)
}

func (idx *SegmentIndex) evalRef(expr Expr) (*roaring.Bitmap, bool, bool) {
	if idx == nil || idx.RowCount == 0 {
		return nil, true, false
	}

	switch expr.Kind {
	case ExprEq:
		field := canonicalField(expr.Field)
		val := NormalizeTerm(expr.Value)
		if isHighCardinalityField(field) {
			if idx.HighCardBloom != nil && !idx.HighCardBloom.MayContainString(field+"\x00"+val) {
				return nil, true, false
			}
			return idx.allRows(), false, true
		}
		bm, exact := idx.Postings.lookupRawRef(field, val)
		if !exact {
			return idx.allRows(), false, true
		}
		return bm, true, false

	case ExprContains:
		tokField := tokenField(expr.Field)
		if tokField == "" {
			return idx.allRows(), false, true
		}
		var scratch [16]string
		tokens := tokenize(expr.Value, scratch[:])
		if len(tokens) == 0 {
			return idx.allRows(), false, true
		}
		var highest uint32
		bms := make([]*roaring.Bitmap, 0, len(tokens))
		for _, tok := range tokens {
			bm, exact := idx.Postings.lookupRawRef(tokField, tok)
			if !exact {
				return idx.allRows(), false, true
			}
			if bm == nil || bm.IsEmpty() {
				return nil, true, false
			}
			if len(tokens) == 1 {
				return bm, true, false
			}
			highest = max(highest, bm.Maximum())
			bms = append(bms, bm)
		}
		candidates := bms[:0]
		for _, bm := range bms {
			if bm.GetCardinality() != uint64(highest)+1 {
				candidates = append(candidates, bm)
			}
		}
		if len(candidates) == 0 {
			return bms[0], true, false
		}
		bms = candidates
		if len(bms) == 1 {
			return bms[0], true, false
		}
		res := intersectPostings(bms)
		if res.IsEmpty() {
			return nil, true, false
		}
		return res, true, true

	case ExprAnd:
		if len(expr.Children) == 0 {
			return idx.allRows(), true, true
		}
		bms := make([]*roaring.Bitmap, 0, 4)
		allExact := true
		for _, child := range expr.Children {
			bm, exact, _ := idx.evalRef(child)
			if !exact {
				allExact = false
				if bm != nil && !bm.IsEmpty() && bm.GetCardinality() < uint64(idx.RowCount) {
					bms = append(bms, bm)
				}
				continue
			}
			if bm == nil || bm.IsEmpty() {
				return nil, true, false
			}
			bms = append(bms, bm)
		}
		if len(bms) == 0 {
			return idx.allRows(), allExact, true
		}
		if len(bms) == 1 {
			return bms[0], allExact, false
		}
		res := intersectPostings(bms)
		if res.IsEmpty() {
			return nil, true, false
		}
		return res, allExact, true

	case ExprOr:
		if len(expr.Children) == 0 {
			return nil, true, false
		}
		bms := make([]*roaring.Bitmap, 0, 4)
		for _, child := range expr.Children {
			bm, exact, _ := idx.evalRef(child)
			if !exact {
				return idx.allRows(), false, true
			}
			if bm != nil && !bm.IsEmpty() {
				bms = append(bms, bm)
			}
		}
		if len(bms) == 0 {
			return nil, true, false
		}
		if len(bms) == 1 {
			return bms[0], true, false
		}
		return roaring.FastOr(bms...), true, true

	case ExprNot:
		if len(expr.Children) != 1 {
			return idx.allRows(), false, true
		}
		bm, exact, _ := idx.evalRef(expr.Children[0])
		if !exact {
			return idx.allRows(), false, true
		}
		return Not(idx.RowCount, bm), true, true

	default:
		return idx.allRows(), false, true
	}
}

func MatchSpan(s *model.Span, expr Expr) bool {
	switch expr.Kind {
	case ExprEq:
		field := canonicalField(expr.Field)
		want := NormalizeTerm(expr.Value)
		switch field {
		case "service":
			return NormalizeTerm(s.ServiceName) == want
		case "name":
			return NormalizeTerm(s.Name) == want
		case "status":
			return NormalizeTerm(s.Status.String()) == want
		case "kind":
			return NormalizeTerm(s.Kind.String()) == want
		default:
			if strings.HasPrefix(field, "attr.") {
				key := strings.TrimPrefix(field, "attr.")
				for i := range s.Attributes {
					if NormalizeTerm(s.Attributes[i].Key) == key && NormalizeTerm(AttrValueString(s.Attributes[i])) == want {
						return true
					}
				}
			}
			return false
		}

	case ExprContains:
		var target string
		switch NormalizeTerm(expr.Field) {
		case "name":
			target = s.Name
		case "status_msg":
			target = s.StatusMsg
		default:
			return false
		}
		return ContainsText(target, expr.Value)

	case ExprAnd:
		for _, c := range expr.Children {
			if !MatchSpan(s, c) {
				return false
			}
		}
		return true

	case ExprOr:
		for _, c := range expr.Children {
			if MatchSpan(s, c) {
				return true
			}
		}
		return false

	case ExprNot:
		if len(expr.Children) != 1 {
			return false
		}
		return !MatchSpan(s, expr.Children[0])

	default:
		return false
	}
}

func MatchLog(l *model.LogRecord, expr Expr) bool {
	switch expr.Kind {
	case ExprEq:
		field := canonicalField(expr.Field)
		want := NormalizeTerm(expr.Value)
		switch field {
		case "service":
			return NormalizeTerm(l.ServiceName) == want
		case "severity":
			return NormalizeTerm(l.Severity.String()) == want
		default:
			if strings.HasPrefix(field, "attr.") {
				key := strings.TrimPrefix(field, "attr.")
				for i := range l.Attributes {
					if NormalizeTerm(l.Attributes[i].Key) == key && NormalizeTerm(AttrValueString(l.Attributes[i])) == want {
						return true
					}
				}
			}
			return false
		}

	case ExprContains:
		if NormalizeTerm(expr.Field) != "body" {
			return false
		}
		return ContainsText(l.Body, expr.Value)

	case ExprAnd:
		for _, c := range expr.Children {
			if !MatchLog(l, c) {
				return false
			}
		}
		return true

	case ExprOr:
		for _, c := range expr.Children {
			if MatchLog(l, c) {
				return true
			}
		}
		return false

	case ExprNot:
		if len(expr.Children) != 1 {
			return false
		}
		return !MatchLog(l, expr.Children[0])

	default:
		return false
	}
}

func (idx *SegmentIndex) MarshalBinary() ([]byte, error) {
	traceBytes := idx.TraceBloom.MarshalBinary()
	hcBytes := idx.HighCardBloom.MarshalBinary()
	postBytes, err := idx.Postings.MarshalBinary()
	if err != nil {
		return nil, err
	}

	out := make([]byte, 0, 1+8+8+4+12+len(traceBytes)+len(hcBytes)+len(postBytes)+8)
	out = append(out, segmentIndexVersion)
	out = binary.LittleEndian.AppendUint64(out, uint64(idx.MinTime))
	out = binary.LittleEndian.AppendUint64(out, uint64(idx.MaxTime))
	out = binary.LittleEndian.AppendUint32(out, idx.RowCount)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(traceBytes)))
	out = append(out, traceBytes...)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(hcBytes)))
	out = append(out, hcBytes...)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(postBytes)))
	out = append(out, postBytes...)
	out = binary.LittleEndian.AppendUint32(out, idx.GranuleRows)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(idx.GranuleTraceBlooms)))
	for _, gb := range idx.GranuleTraceBlooms {
		gbBytes := gb.MarshalBinary()
		out = binary.LittleEndian.AppendUint32(out, uint32(len(gbBytes)))
		out = append(out, gbBytes...)
	}
	return out, nil
}

func UnmarshalSegmentIndex(data []byte) (*SegmentIndex, error) {
	if len(data) < 21 {
		return nil, ErrCorruptIndex
	}
	if data[0] != segmentIndexVersion {
		return nil, ErrCorruptIndex
	}
	minTime := int64(binary.LittleEndian.Uint64(data[1:9]))
	maxTime := int64(binary.LittleEndian.Uint64(data[9:17]))
	rowCount := binary.LittleEndian.Uint32(data[17:21])
	pos := 21

	readU32 := func() (uint32, error) {
		if len(data)-pos < 4 {
			return 0, ErrCorruptIndex
		}
		v := binary.LittleEndian.Uint32(data[pos : pos+4])
		pos += 4
		return v, nil
	}
	readSlice := func() ([]byte, error) {
		n, err := readU32()
		if err != nil || int(n) > len(data)-pos {
			return nil, ErrCorruptIndex
		}
		s := data[pos : pos+int(n)]
		pos += int(n)
		return s, nil
	}

	traceRaw, err := readSlice()
	if err != nil {
		return nil, err
	}
	hcRaw, err := readSlice()
	if err != nil {
		return nil, err
	}
	postRaw, err := readSlice()
	if err != nil {
		return nil, err
	}

	var granuleRows uint32
	var granuleBlooms []*Bloom
	if pos < len(data) {
		granuleRows, err = readU32()
		if err != nil {
			return nil, err
		}
		gbCount, err := readU32()
		if err != nil || gbCount > maxPostingsFields {
			return nil, ErrCorruptIndex
		}
		if gbCount > 0 {
			granuleBlooms = make([]*Bloom, gbCount)
			for i := uint32(0); i < gbCount; i++ {
				gbRaw, err := readSlice()
				if err != nil {
					return nil, err
				}
				if len(gbRaw) > 0 {
					gb, err := UnmarshalBloom(gbRaw)
					if err != nil {
						return nil, ErrCorruptIndex
					}
					granuleBlooms[i] = gb
				}
			}
		}
	}
	if pos != len(data) {
		return nil, ErrCorruptIndex
	}

	var traceBloom *Bloom
	if len(traceRaw) > 0 {
		traceBloom, err = UnmarshalBloom(traceRaw)
		if err != nil {
			return nil, ErrCorruptIndex
		}
	}
	var hcBloom *Bloom
	if len(hcRaw) > 0 {
		hcBloom, err = UnmarshalBloom(hcRaw)
		if err != nil {
			return nil, ErrCorruptIndex
		}
	}
	postings, err := UnmarshalPostings(postRaw)
	if err != nil || postings.RowCount() != rowCount {
		return nil, ErrCorruptIndex
	}

	return &SegmentIndex{
		MinTime:            minTime,
		MaxTime:            maxTime,
		RowCount:           rowCount,
		GranuleRows:        granuleRows,
		TraceBloom:         traceBloom,
		HighCardBloom:      hcBloom,
		GranuleTraceBlooms: granuleBlooms,
		Postings:           postings,
	}, nil
}

func AttrValueString(a model.Attribute) string {
	switch a.Type {
	case model.AttrString:
		return a.StrVal
	case model.AttrInt:
		return strconv.FormatInt(a.IntVal, 10)
	case model.AttrFloat:
		return strconv.FormatFloat(a.FltVal, 'g', -1, 64)
	case model.AttrBool:
		return strconv.FormatBool(a.BoolVal)
	default:
		return ""
	}
}

func canonicalField(field string) string {
	f := NormalizeTerm(field)
	switch f {
	case "service", "service.name":
		return "service"
	case "name", "status", "kind", "severity":
		return f
	default:
		if strings.HasPrefix(f, "attr.") {
			return f
		}
		return "attr." + f
	}
}

func tokenField(field string) string {
	switch NormalizeTerm(field) {
	case "name":
		return "tok.name"
	case "status_msg":
		return "tok.status_msg"
	case "body":
		return "tok.body"
	default:
		return ""
	}
}
