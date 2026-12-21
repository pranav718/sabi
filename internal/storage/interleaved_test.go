package storage

import (
	"cmp"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
)

const (
	interleavedBaseTime = int64(1_733_400_000_000_000_000)
	interleavedSpacing  = int64(40 * time.Microsecond)
)

func interleavedSpans(requests int) []model.Span {
	return interleavedSpansAt(requests, func(i int) int64 {
		return interleavedBaseTime + int64(i)*interleavedSpacing
	})
}

func interleavedSpansAt(requests int, baseAt func(int) int64) []model.Span {
	steps := [...]struct {
		service, route     string
		parent, start, end int
	}{
		{"gateway", "/checkout", -1, 0, 160},
		{"checkout", "/orders", 0, 2, 158},
		{"auth", "/verify", 1, 4, 14},
		{"cart", "/items", 1, 16, 47},
		{"catalog", "/products", 3, 18, 33},
		{"pricing", "/quote", 3, 34, 44},
		{"profile", "/address", 1, 17, 36},
		{"inventory", "/reserve", 1, 49, 70},
		{"shipping", "/rates", 1, 51, 72},
		{"tax", "/estimate", 1, 74, 84},
		{"payments", "/charge", 1, 86, 132},
		{"fraud", "/score", 10, 88, 103},
		{"ledger", "/debit", 10, 105, 128},
		{"orders", "/confirm", 1, 134, 154},
		{"cart", "/clear", 13, 136, 143},
		{"notifications", "/receipt", 13, 145, 152},
	}
	rng := rand.New(rand.NewPCG(42, 99))
	spans := make([]model.Span, 0, requests*len(steps))
	for i := range requests {
		var trace model.TraceID
		fillRandBytes(rng, trace[:])
		req := trace.String()
		base := baseAt(i)
		tick := int64(time.Millisecond) + rng.Int64N(int64(time.Millisecond))
		first := len(spans)
		for _, step := range steps {
			var id, parent model.SpanID
			fillRandBytes(rng, id[:])
			if step.parent >= 0 {
				parent = spans[first+step.parent].SpanID
			}
			status, code := model.StatusOk, int64(200)
			if step.service == "notifications" && i%50 == 0 {
				status, code = model.StatusError, 503
			}
			spans = append(spans, model.Span{
				TraceID: trace, SpanID: id, ParentSpanID: parent,
				ServiceName: step.service, Name: "POST " + step.route,
				Kind: model.SpanKindServer, Status: status,
				StartTime: base + int64(step.start)*tick,
				EndTime:   base + int64(step.end)*tick,
				Attributes: []model.Attribute{
					model.StringAttr("http.request.method", "POST"),
					model.StringAttr("http.route", step.route),
					model.IntAttr("http.response.status_code", code),
					model.IntAttr("http.request.body.size", rng.Int64N(4096)),
					model.IntAttr("http.response.body.size", rng.Int64N(8192)),
					model.StringAttr("server.address", step.service+".shop.svc"),
					model.IntAttr("server.port", 8080),
					model.StringAttr("network.protocol.version", "2"),
					model.StringAttr("url.scheme", "https"),
					model.StringAttr("service.version", "1.3.2"),
					model.StringAttr("deployment.environment.name", "production"),
					model.StringAttr("cloud.region", "us-east-1"),
					model.StringAttr("k8s.namespace.name", "shop"),
					model.StringAttr("k8s.pod.name", step.service+"-"+strconv.Itoa(rng.IntN(32))),
					model.StringAttr("telemetry.sdk.language", "go"),
					model.StringAttr("request.id", req),
					model.IntAttr("tenant.id", int64(i%64)),
					model.IntAttr("cart.items", int64(1+i%12)),
					model.StringAttr("currency", "USD"),
					model.BoolAttr("user.guest", i%5 == 0),
				},
			})
		}
	}
	slices.SortStableFunc(spans, func(a, b model.Span) int {
		return cmp.Compare(a.StartTime, b.StartTime)
	})
	return spans
}

func TestInterleavedSpans(t *testing.T) {
	const requests = 1024
	spans := interleavedSpans(requests)
	counts := make(map[model.TraceID]int)
	seen := make(map[model.SpanID]model.TraceID)
	groups := make(map[int]bool)
	for i, s := range spans {
		if s.TraceID.IsZero() || s.SpanID.IsZero() || len(s.Attributes) < 20 || s.EndTime <= s.StartTime {
			t.Fatalf("invalid span at row %d", i)
		}
		if i > 0 && s.StartTime < spans[i-1].StartTime {
			t.Fatalf("out-of-order span at row %d", i)
		}
		if counts[s.TraceID] == 0 {
			if !s.ParentSpanID.IsZero() {
				t.Fatalf("expected root at row %d", i)
			}
		} else if seen[s.ParentSpanID] != s.TraceID {
			t.Fatalf("invalid parent at row %d", i)
		}
		seen[s.SpanID] = s.TraceID
		counts[s.TraceID]++
		if s.TraceID == spans[0].TraceID {
			groups[i/SpanGranuleRows] = true
		}
	}
	if len(counts) != requests || len(seen) != 16*requests || len(groups) != 4 {
		t.Fatalf("got %d traces, %d span ids, first trace in %d granules", len(counts), len(seen), len(groups))
	}
	for id, count := range counts {
		if count != 16 {
			t.Fatalf("trace %s has %d spans", id, count)
		}
	}
}
