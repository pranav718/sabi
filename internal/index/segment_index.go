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
	MinTime       int64
	MaxTime       int64
	RowCount      uint32
	TraceBloom    *Bloom
	HighCardBloom *Bloom
	Postings      *PostingsIndex
}

func BuildSpanIndex(spans []model.Span, maxCardinality int) *SegmentIndex {
	n := len(spans)
	idx := &SegmentIndex{
		RowCount:      uint32(n),
		TraceBloom:    NewBloom(max(n, 1), DefaultBloomFPRate),
		HighCardBloom: NewBloom(max(n, 1), DefaultBloomFPRate),
		Postings:      NewPostingsIndex(uint32(n), maxCardinality),
	}
	if n == 0 {
		return idx
	}

	idx.MinTime = spans[0].StartTime
	idx.MaxTime = spans[0].StartTime

	for i := range spans {
		s := &spans[i]
		rowID := uint32(i)

		if s.StartTime < idx.MinTime {
			idx.MinTime = s.StartTime
		}
		if s.StartTime > idx.MaxTime {
			idx.MaxTime = s.StartTime
		}
		if s.EndTime > idx.MaxTime {
			idx.MaxTime = s.EndTime
		}

		if !s.TraceID.IsZero() {
			idx.TraceBloom.AddTraceID(s.TraceID)
		}

		idx.Postings.Add("service", s.ServiceName, rowID)
		idx.Postings.Add("name", s.Name, rowID)
		idx.Postings.Add("status", s.Status.String(), rowID)
		idx.Postings.Add("kind", s.Kind.String(), rowID)

		for _, tok := range Tokenize(s.Name) {
			idx.Postings.AddRawTerm("tok.name", tok, rowID)
		}
		for _, tok := range Tokenize(s.StatusMsg) {
			idx.Postings.AddRawTerm("tok.status_msg", tok, rowID)
		}

		for j := range s.Attributes {
			a := &s.Attributes[j]
			field := "attr." + NormalizeTerm(a.Key)
			val := AttrValueString(*a)
			if IsHighCardinalityField(field) {
				idx.HighCardBloom.AddString(field + "\x00" + NormalizeTerm(val))
				idx.Postings.Add(field, val, rowID)
				continue
			}
			idx.Postings.Add(field, val, rowID)
		}
	}
	return idx
}

func BuildLogIndex(logs []model.LogRecord, maxCardinality int) *SegmentIndex {
	n := len(logs)
	idx := &SegmentIndex{
		RowCount:      uint32(n),
		TraceBloom:    NewBloom(max(n, 1), DefaultBloomFPRate),
		HighCardBloom: NewBloom(max(n, 1), DefaultBloomFPRate),
		Postings:      NewPostingsIndex(uint32(n), maxCardinality),
	}
	if n == 0 {
		return idx
	}

	hasTime := false
	for i := range logs {
		l := &logs[i]
		rowID := uint32(i)

		ts := l.Timestamp
		if ts == 0 {
			ts = l.ObservedTime
		}
		if !hasTime {
			idx.MinTime, idx.MaxTime, hasTime = ts, ts, true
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
		}

		idx.Postings.Add("service", l.ServiceName, rowID)
		idx.Postings.Add("severity", l.Severity.String(), rowID)

		for _, tok := range Tokenize(l.Body) {
			idx.Postings.AddRawTerm("tok.body", tok, rowID)
		}

		for j := range l.Attributes {
			a := &l.Attributes[j]
			field := "attr." + NormalizeTerm(a.Key)
			val := AttrValueString(*a)
			if IsHighCardinalityField(field) {
				idx.HighCardBloom.AddString(field + "\x00" + NormalizeTerm(val))
				idx.Postings.Add(field, val, rowID)
				continue
			}
			idx.Postings.Add(field, val, rowID)
		}
	}
	return idx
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

func (idx *SegmentIndex) allRows() *roaring.Bitmap {
	u := roaring.New()
	if idx.RowCount > 0 {
		u.AddRange(0, uint64(idx.RowCount))
	}
	return u
}

func (idx *SegmentIndex) Eval(expr Expr) (*roaring.Bitmap, bool) {
	if idx == nil || idx.RowCount == 0 {
		return roaring.New(), true
	}

	switch expr.Kind {
	case ExprEq:
		field := canonicalField(expr.Field)
		val := NormalizeTerm(expr.Value)
		if IsHighCardinalityField(field) {
			if idx.HighCardBloom != nil && !idx.HighCardBloom.MayContainString(field+"\x00"+val) {
				return roaring.New(), true
			}
			return idx.allRows(), false
		}
		bm, exact := idx.Postings.Lookup(field, val)
		if !exact {
			return idx.allRows(), false
		}
		return bm, true

	case ExprContains:
		tokField := tokenField(expr.Field)
		if tokField == "" {
			return idx.allRows(), false
		}
		tokens := Tokenize(expr.Value)
		if len(tokens) == 0 {
			return idx.allRows(), true
		}
		var res *roaring.Bitmap
		for _, tok := range tokens {
			bm, exact := idx.Postings.LookupRawTerm(tokField, tok)
			if !exact {
				return idx.allRows(), false
			}
			if res == nil {
				res = bm
			} else {
				res.And(bm)
			}
			if res.IsEmpty() {
				return res, true
			}
		}
		return res, true

	case ExprAnd:
		if len(expr.Children) == 0 {
			return idx.allRows(), true
		}
		var res *roaring.Bitmap
		allExact := true
		for _, child := range expr.Children {
			bm, exact := idx.Eval(child)
			if !exact {
				allExact = false
			}
			if exact && bm.IsEmpty() {
				return roaring.New(), true
			}
			if res == nil {
				res = bm
			} else {
				res.And(bm)
			}
			if allExact && res.IsEmpty() {
				return res, true
			}
		}
		return res, allExact

	case ExprOr:
		if len(expr.Children) == 0 {
			return roaring.New(), true
		}
		res := roaring.New()
		for _, child := range expr.Children {
			bm, exact := idx.Eval(child)
			if !exact {
				return idx.allRows(), false
			}
			res.Or(bm)
		}
		return res, true

	case ExprNot:
		if len(expr.Children) != 1 {
			return idx.allRows(), false
		}
		bm, exact := idx.Eval(expr.Children[0])
		if !exact {
			return idx.allRows(), false
		}
		return Not(idx.RowCount, bm), true

	default:
		return idx.allRows(), false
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
		need := Tokenize(expr.Value)
		if len(need) == 0 {
			return true
		}
		have := Tokenize(target)
		for _, tok := range need {
			found := false
			for _, h := range have {
				if h == tok {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true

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
		need := Tokenize(expr.Value)
		if len(need) == 0 {
			return true
		}
		have := Tokenize(l.Body)
		for _, tok := range need {
			found := false
			for _, h := range have {
				if h == tok {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true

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

	out := make([]byte, 0, 1+8+8+4+12+len(traceBytes)+len(hcBytes)+len(postBytes))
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

	readSlice := func() ([]byte, error) {
		if len(data)-pos < 4 {
			return nil, ErrCorruptIndex
		}
		n := binary.LittleEndian.Uint32(data[pos : pos+4])
		pos += 4
		if int(n) > len(data)-pos {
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
	if err != nil {
		return nil, ErrCorruptIndex
	}

	return &SegmentIndex{
		MinTime:       minTime,
		MaxTime:       maxTime,
		RowCount:      rowCount,
		TraceBloom:    traceBloom,
		HighCardBloom: hcBloom,
		Postings:      postings,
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
