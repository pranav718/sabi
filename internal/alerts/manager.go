package alerts

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"time"

	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/query"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/wire"
)

type State string

const (
	StateOK      State = "ok"
	StatePending State = "pending"
	StateFiring  State = "firing"
)

type RuleStatus struct {
	Name             string            `json:"name"`
	Query            string            `json:"query"`
	State            State             `json:"state"`
	LastValue        any               `json:"last_value"`
	MatchingGroup    string            `json:"matching_group,omitempty"`
	LastEvaluated    *time.Time        `json:"last_evaluated,omitempty"`
	PendingSince     *time.Time        `json:"pending_since,omitempty"`
	FiringSince      *time.Time        `json:"firing_since,omitempty"`
	Fires            uint64            `json:"fires"`
	LastError        string            `json:"last_error,omitempty"`
	LastWebhookError string            `json:"last_webhook_error,omitempty"`
	Labels           map[string]string `json:"labels,omitempty"`
}

type WebhookPayload struct {
	Rule      string            `json:"rule"`
	Status    string            `json:"status"`
	Query     string            `json:"query"`
	Value     any               `json:"value"`
	Threshold float64           `json:"threshold"`
	Condition Operator          `json:"condition"`
	Group     string            `json:"group,omitempty"`
	Labels    map[string]string `json:"labels,omitempty"`
	Timestamp time.Time         `json:"timestamp"`
}

type groupState struct {
	state        State
	pendingSince *time.Time
	firingSince  *time.Time
	lastValue    float64
}

type ruleEntry struct {
	evalMu  sync.Mutex
	rule    Rule
	planErr error
	status  RuleStatus
	groups  map[string]*groupState
}

type Manager struct {
	engine *storage.Engine
	client *http.Client
	mu     sync.Mutex
	rules  []*ruleEntry
}

func NewManager(engine *storage.Engine, rules []Rule) *Manager {
	entries := make([]*ruleEntry, len(rules))
	for i, r := range rules {
		if r.Window <= 0 {
			r.Window = Duration(DefaultWindow)
		}
		var planErr error
		if r.plan == nil {
			if parsed, err := query.Parse(r.Query); err != nil {
				planErr = err
			} else {
				r.plan = query.Plan(parsed)
			}
		}
		entries[i] = &ruleEntry{
			rule:    r,
			planErr: planErr,
			groups:  make(map[string]*groupState),
			status: RuleStatus{
				Name:      r.Name,
				Query:     r.Query,
				State:     StateOK,
				LastValue: 0.0,
				Labels:    cloneMap(r.Labels),
			},
		}
	}
	return &Manager{
		engine: engine,
		client: &http.Client{
			Timeout: 5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		rules: entries,
	}
}

func (m *Manager) Start(ctx context.Context) func() {
	if len(m.rules) == 0 {
		return func() {}
	}
	runCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for _, entry := range m.rules {
		iv := entry.rule.Interval.Duration()
		if iv <= 0 {
			iv = DefaultInterval
		}
		wg.Add(1)
		go func(e *ruleEntry, interval time.Duration) {
			defer wg.Done()
			m.evalEntry(runCtx, e, time.Now())
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-runCtx.Done():
					return
				case now := <-ticker.C:
					m.evalEntry(runCtx, e, now)
				}
			}
		}(entry, iv)
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			cancel()
			wg.Wait()
			m.client.CloseIdleConnections()
		})
	}
}

func (m *Manager) EvaluateOnce(ctx context.Context, now time.Time) {
	m.mu.Lock()
	entries := slices.Clone(m.rules)
	m.mu.Unlock()

	for _, entry := range entries {
		if ctx.Err() != nil {
			return
		}
		m.evalEntry(ctx, entry, now)
	}
}

func (m *Manager) evalEntry(ctx context.Context, entry *ruleEntry, now time.Time) {
	entry.evalMu.Lock()
	defer entry.evalMu.Unlock()

	r := entry.rule
	var res *query.Result
	err := entry.planErr
	if err == nil {
		minTS := max(int64(0), now.Add(-r.Window.Duration()).UnixNano())
		maxTS := now.UnixNano()
		res, err = query.NewExecutor(alertStore{ctx: ctx, engine: m.engine}).ExecutePlan(r.plan, query.ExecOptions{
			MinTime: minTS,
			MaxTime: maxTS,
		})
	}
	if err != nil && ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return
	}

	var evals []groupEval
	var summaryVal float64
	var summaryGroup string
	if err == nil {
		evals, summaryVal, summaryGroup = evaluateResult(r, res)
	}

	var hookPayloads []*WebhookPayload

	m.mu.Lock()
	ts := now
	entry.status.LastEvaluated = &ts
	if err != nil {
		entry.status.LastError = err.Error()
		m.mu.Unlock()
		return
	}

	entry.status.LastError = ""
	seenGroups := make(map[string]struct{}, len(evals))
	for _, ev := range evals {
		seenGroups[ev.group] = struct{}{}
		gs := entry.groups[ev.group]
		if ev.matched {
			if gs == nil {
				gs = &groupState{state: StateOK}
				entry.groups[ev.group] = gs
			}
			gs.lastValue = ev.value
			switch gs.state {
			case StateOK:
				if r.For == 0 {
					gs.state = StateFiring
					gs.pendingSince = nil
					gs.firingSince = &ts
					entry.status.Fires++
					if r.WebhookURL != "" {
						hookPayloads = append(hookPayloads, buildPayload(r, "firing", ev.value, ev.group, ts))
					}
				} else {
					gs.state = StatePending
					gs.pendingSince = &ts
				}
			case StatePending:
				if gs.pendingSince != nil && now.Sub(*gs.pendingSince) >= r.For.Duration() {
					gs.state = StateFiring
					gs.firingSince = &ts
					entry.status.Fires++
					if r.WebhookURL != "" {
						hookPayloads = append(hookPayloads, buildPayload(r, "firing", ev.value, ev.group, ts))
					}
				}
			}
		} else if gs != nil {
			if gs.state == StateFiring && r.WebhookURL != "" {
				hookPayloads = append(hookPayloads, buildPayload(r, "resolved", ev.value, ev.group, ts))
			}
			delete(entry.groups, ev.group)
		}
	}

	// Resolve and clear any previously tracked groups absent from this window.
	var staleGroups []string
	for grp := range entry.groups {
		if _, ok := seenGroups[grp]; !ok {
			staleGroups = append(staleGroups, grp)
		}
	}
	slices.Sort(staleGroups)
	for _, grp := range staleGroups {
		gs := entry.groups[grp]
		if gs.state == StateFiring && r.WebhookURL != "" {
			hookPayloads = append(hookPayloads, buildPayload(r, "resolved", 0, grp, ts))
		}
		delete(entry.groups, grp)
	}

	// Derive aggregate rule status from highest-severity active group.
	var activeNames []string
	for grp := range entry.groups {
		activeNames = append(activeNames, grp)
	}
	slices.Sort(activeNames)
	var chosen *groupState
	var chosenName string
	for _, grp := range activeNames {
		gs := entry.groups[grp]
		if chosen == nil || (gs.state == StateFiring && chosen.state != StateFiring) {
			chosen = gs
			chosenName = grp
		}
	}
	if chosen != nil {
		entry.status.State = chosen.state
		entry.status.MatchingGroup = chosenName
		entry.status.LastValue = wire.Number(chosen.lastValue)
		entry.status.PendingSince = chosen.pendingSince
		entry.status.FiringSince = chosen.firingSince
	} else {
		entry.status.State = StateOK
		entry.status.MatchingGroup = summaryGroup
		entry.status.LastValue = wire.Number(summaryVal)
		entry.status.PendingSince = nil
		entry.status.FiringSince = nil
	}
	webhookURL := r.WebhookURL
	m.mu.Unlock()

	if len(hookPayloads) > 0 {
		var lastHookErr error
		for _, payload := range hookPayloads {
			if hookErr := m.sendWebhook(ctx, webhookURL, payload); hookErr != nil {
				if ctx.Err() != nil && errors.Is(hookErr, ctx.Err()) {
					return
				}
				lastHookErr = hookErr
			}
		}
		m.mu.Lock()
		if lastHookErr != nil {
			entry.status.LastWebhookError = lastHookErr.Error()
		} else {
			entry.status.LastWebhookError = ""
		}
		m.mu.Unlock()
	}
}

func (m *Manager) sendWebhook(ctx context.Context, webhookURL string, payload *WebhookPayload) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, webhookURL, bytes.NewReader(body))
	if err != nil {
		return sanitizeWebhookErr(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := m.client.Do(req)
	if err != nil {
		return sanitizeWebhookErr(err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("webhook returned HTTP %d", resp.StatusCode)
	}
	return nil
}

func sanitizeWebhookErr(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return fmt.Errorf("webhook %s failed: %w", ue.Op, ue.Err)
	}
	return err
}

func (m *Manager) Statuses() []RuleStatus {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]RuleStatus, len(m.rules))
	for i, entry := range m.rules {
		s := entry.status
		s.Labels = cloneMap(s.Labels)
		s.LastEvaluated = cloneTimePtr(s.LastEvaluated)
		s.PendingSince = cloneTimePtr(s.PendingSince)
		s.FiringSince = cloneTimePtr(s.FiringSince)
		out[i] = s
	}
	slices.SortFunc(out, func(a, b RuleStatus) int {
		return cmp.Compare(a.Name, b.Name)
	})
	return out
}

func cloneTimePtr(src *time.Time) *time.Time {
	if src == nil {
		return nil
	}
	cp := *src
	return &cp
}

type groupEval struct {
	group   string
	value   float64
	matched bool
}

func evaluateResult(r Rule, res *query.Result) ([]groupEval, float64, string) {
	if len(res.Groups) > 0 {
		evals := make([]groupEval, len(res.Groups))
		bestVal := res.Groups[0].Value
		bestGroup := res.Groups[0].Group
		for i, g := range res.Groups {
			evals[i] = groupEval{
				group:   g.Group,
				value:   g.Value,
				matched: Compare(g.Value, r.Condition, r.Threshold),
			}
			if math.IsNaN(bestVal) || (!math.IsNaN(g.Value) && g.Value > bestVal) {
				bestVal = g.Value
				bestGroup = g.Group
			}
		}
		slices.SortFunc(evals, func(a, b groupEval) int {
			return cmp.Compare(a.group, b.group)
		})
		return evals, bestVal, bestGroup
	}
	if r.plan != nil && r.plan.Query != nil && r.plan.Query.Agg != nil {
		agg := r.plan.Query.Agg
		if agg.Func != query.AggCount || index.NormalizeTerm(agg.GroupBy) != "" {
			return nil, 0, ""
		}
	}
	val := float64(res.Matched)
	return []groupEval{{group: "", value: val, matched: Compare(val, r.Condition, r.Threshold)}}, val, ""
}

func buildPayload(r Rule, status string, val float64, group string, ts time.Time) *WebhookPayload {
	return &WebhookPayload{
		Rule:      r.Name,
		Status:    status,
		Query:     r.Query,
		Value:     wire.Number(val),
		Threshold: r.Threshold,
		Condition: r.Condition,
		Group:     group,
		Labels:    cloneMap(r.Labels),
		Timestamp: ts,
	}
}

func cloneMap(src map[string]string) map[string]string {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string]string, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

type alertStore struct {
	ctx    context.Context
	engine *storage.Engine
}

func (s alertStore) FindTrace(id model.TraceID) ([]model.Span, error) {
	return s.engine.FindTraceContext(s.ctx, id)
}

func (s alertStore) QuerySpans(start, end int64, expr *index.Expr) ([]model.Span, error) {
	return s.engine.QuerySpansContext(s.ctx, start, end, expr)
}

func (s alertStore) CountSpans(start, end int64, expr *index.Expr) (int, error) {
	return s.engine.CountSpansContext(s.ctx, start, end, expr)
}

func (s alertStore) SpanDurations(start, end int64, expr *index.Expr) ([]float64, error) {
	return s.engine.SpanDurationsContext(s.ctx, start, end, expr)
}

func (s alertStore) QuerySpansLimit(start, end int64, expr *index.Expr, limit int) ([]model.Span, int, error) {
	return s.engine.QuerySpansLimitContext(s.ctx, start, end, expr, limit)
}
