package index

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/pranav718/sabi/internal/model"
)

func refAddAttrs(idx *SegmentIndex, attrs []model.Attribute, row uint32) {
	for i := range attrs {
		a := &attrs[i]
		field := "attr." + NormalizeTerm(a.Key)
		if isHighCardinalityField(field) {
			idx.HighCardBloom.AddString(field + "\x00" + NormalizeTerm(AttrValueString(*a)))
			idx.Postings.dropped[field] = struct{}{}
			continue
		}
		if _, dropped := idx.Postings.dropped[field]; !dropped {
			idx.Postings.insert(field, NormalizeTerm(AttrValueString(*a)), row)
		}
	}
}

func TestRepeatedAttributePostings(t *testing.T) {
	// Use the same index builder, but insert the reference attributes one
	// at a time without reusing any bitmaps across rows.
	got, want := NewSpanIndexBuilder(8, 3, 1), NewSpanIndexBuilder(8, 3, 1)
	for i, env := range []string{"prod", "prod", "stage", "dev", "test", "prod", "prod", "prod"} {
		key := "Env"
		if i >= 2 && i <= 4 {
			key = "env"
		}
		attrs := []model.Attribute{
			model.StringAttr(key, env), model.IntAttr("code", int64(i/3)),
			model.StringAttr("mixed", ""), model.IntAttr("mixed", 0),
			model.StringAttr("long", strings.Repeat("v", 129)),
		}
		for k := range 70 {
			attrs = append(attrs, model.StringAttr(fmt.Sprintf("extra%d", k), env))
		}
		attrs = append(attrs, model.StringAttr("request_id", env))
		got.AddGranule([]model.Span{{Attributes: attrs}})
		want.AddGranule([]model.Span{{}})
		refAddAttrs(want.idx, attrs, uint32(i))
	}
	a, err := got.Finish().MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	b, err := want.Finish().MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(a, b) {
		t.Fatal("repeated attributes changed encoded postings or bloom filters")
	}
}
