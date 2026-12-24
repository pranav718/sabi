package alerts

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/pranav718/sabi/internal/changes"
	"github.com/pranav718/sabi/internal/query"
)

const (
	DefaultWindow        = 5 * time.Minute
	DefaultInterval      = 30 * time.Second
	maxAlertsConfigBytes = 4 << 20
)

type Operator string

const (
	OpGT  Operator = "gt"
	OpGTE Operator = "gte"
	OpLT  Operator = "lt"
	OpLTE Operator = "lte"
	OpEQ  Operator = "eq"
	OpNEQ Operator = "neq"
)

type Duration time.Duration

func (d Duration) Duration() time.Duration { return time.Duration(d) }

func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

func (d *Duration) UnmarshalJSON(data []byte) error {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if strings.TrimSpace(raw) == "" {
		*d = 0
		return nil
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil {
		return err
	}
	*d = Duration(parsed)
	return nil
}

type Rule struct {
	Name       string            `json:"name"`
	Query      string            `json:"query,omitempty"`
	Change     string            `json:"change,omitempty"`
	Window     Duration          `json:"window"`
	Interval   Duration          `json:"interval"`
	For        Duration          `json:"for,omitempty"`
	Condition  Operator          `json:"condition,omitempty"`
	Threshold  float64           `json:"threshold,omitempty"`
	WebhookURL string            `json:"webhook_url,omitempty"`
	Labels     map[string]string `json:"labels,omitempty"`

	plan *query.ExecutionPlan
}

type configRule struct {
	Rule
	Threshold *float64 `json:"threshold"`
}

type configFile struct {
	Rules []configRule `json:"rules"`
}

func LoadConfig(path string) ([]Rule, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxAlertsConfigBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxAlertsConfigBytes {
		return nil, fmt.Errorf("alerts config exceeds %d MiB limit", maxAlertsConfigBytes>>20)
	}
	return ParseConfig(data)
}

func alertPlan(raw string) (*query.ExecutionPlan, error) {
	q, err := query.Parse(raw)
	if err != nil {
		return nil, err
	}
	if q.Bucket > 0 || q.JoinLogs {
		return nil, errors.New("alert rules require one value per group")
	}
	return query.Plan(q), nil
}

func (r *Rule) prepareChange() error {
	r.Change = strings.TrimSpace(r.Change)
	if r.Window == 0 {
		r.Window = Duration(changes.DefaultWindow)
	}
	switch r.Change {
	case "slower", "more_calls", "new_call", "new_error":
	default:
		return fmt.Errorf("unsupported change %q", r.Change)
	}
	if r.Query != "" || r.Condition != "" || r.Threshold != 0 {
		return errors.New("change rules cannot set query, condition or threshold")
	}
	if w := r.Window.Duration(); w < time.Minute || w > 24*time.Hour {
		return errors.New("change window must be between 1m and 24h")
	}
	return nil
}

func ParseConfig(data []byte) ([]Rule, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()

	var cfg configFile
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("parse alerts config: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, errors.New("parse alerts config: trailing tokens")
	}

	rules := make([]Rule, len(cfg.Rules))
	seen := make(map[string]struct{}, len(cfg.Rules))
	for i, cr := range cfg.Rules {
		r := &rules[i]
		*r = cr.Rule
		r.Name = strings.TrimSpace(r.Name)
		if r.Name == "" {
			return nil, fmt.Errorf("alert rule %d: name must not be empty", i)
		}
		if _, dup := seen[r.Name]; dup {
			return nil, fmt.Errorf("duplicate alert rule name %q", r.Name)
		}
		seen[r.Name] = struct{}{}

		if r.Window < 0 {
			return nil, fmt.Errorf("alert rule %q: window must not be negative", r.Name)
		}
		if r.Interval < 0 {
			return nil, fmt.Errorf("alert rule %q: interval must not be negative", r.Name)
		}
		if r.Interval == 0 {
			r.Interval = Duration(DefaultInterval)
		}
		if r.For < 0 {
			return nil, fmt.Errorf("alert rule %q: for must not be negative", r.Name)
		}

		if cr.Change != "" {
			if cr.Threshold != nil {
				return nil, fmt.Errorf("alert rule %q: change rule must not set threshold", r.Name)
			}
			if err := r.prepareChange(); err != nil {
				return nil, fmt.Errorf("alert rule %q: %w", r.Name, err)
			}
		} else {
			plan, err := alertPlan(r.Query)
			if err != nil {
				return nil, fmt.Errorf("alert rule %q invalid query: %w", r.Name, err)
			}
			r.plan = plan

			if r.Window == 0 {
				r.Window = Duration(DefaultWindow)
			}
			switch r.Condition {
			case OpGT, OpGTE, OpLT, OpLTE, OpEQ, OpNEQ:
			default:
				return nil, fmt.Errorf("alert rule %q: invalid condition %q", r.Name, r.Condition)
			}
			if cr.Threshold != nil {
				r.Threshold = *cr.Threshold
			}
			if math.IsNaN(r.Threshold) || math.IsInf(r.Threshold, 0) {
				return nil, fmt.Errorf("alert rule %q: threshold must be finite", r.Name)
			}
		}

		if r.WebhookURL != "" {
			u, err := url.Parse(r.WebhookURL)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
				return nil, fmt.Errorf("alert rule %q: invalid webhook_url %q", r.Name, r.WebhookURL)
			}
		}
	}
	return rules, nil
}

func Compare(value float64, op Operator, threshold float64) bool {
	if math.IsNaN(value) {
		return false
	}
	switch op {
	case OpGT:
		return value > threshold
	case OpGTE:
		return value >= threshold
	case OpLT:
		return value < threshold
	case OpLTE:
		return value <= threshold
	case OpEQ:
		return value == threshold
	case OpNEQ:
		return value != threshold
	default:
		return false
	}
}
