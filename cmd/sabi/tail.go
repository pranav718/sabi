package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/charmbracelet/x/term"
)

type tailRow struct{ id, text string }

type tailHistory struct {
	mu    sync.Mutex
	rows  [500]tailRow
	total int
}

func (h *tailHistory) add(data []byte) error {
	var s struct {
		TraceID               string `json:"trace_id"`
		Status, Service, Name string
		Duration              int64 `json:"duration_ns"`
	}
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	var traceID string
	if id, err := parseNonzeroTraceID(s.TraceID, "trace ID"); err == nil {
		traceID = id.String()
	}
	field := func(v string) string {
		return terminalText(clipUTF8(v, 256))
	}
	row := tailRow{traceID, fmt.Sprintf("%-5s %9s  %s / %s", field(s.Status), formatDurationNS(s.Duration), field(s.Service), field(s.Name))}
	h.mu.Lock()
	h.rows[h.total%len(h.rows)] = row
	h.total++
	h.mu.Unlock()
	return nil
}

func (h *tailHistory) snapshot(dst []tailRow) []tailRow {
	h.mu.Lock()
	defer h.mu.Unlock()
	for i := range min(h.total, len(h.rows)) {
		dst = append(dst, h.rows[(h.total-1-i)%len(h.rows)])
	}
	return dst
}

func interactiveTail(ctx context.Context, in io.Reader, out io.Writer, client apiClient, query string) error {
	input, okIn := in.(*os.File)
	output, okOut := out.(*os.File)
	if !okIn || !okOut || !term.IsTerminal(input.Fd()) || !term.IsTerminal(output.Fd()) {
		return errors.New("--interactive requires a terminal for stdin and stdout")
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	m := &tailModel{ctx: ctx, client: client, done: done}
	var streamErr error
	go func() {
		defer close(done)
		streamErr = streamTail(ctx, client, query, 0, m.history.add)
	}()
	p := tea.NewProgram(m, tea.WithContext(ctx), tea.WithInput(in), tea.WithOutput(out), tea.WithoutSignalHandler())
	_, err := p.Run()
	stopped := ctx.Err() != nil
	cancel()
	<-done
	if stopped {
		return nil
	}
	if err != nil {
		return err
	}
	if streamErr != nil {
		return errors.New(terminalText(client.redact(streamErr.Error())))
	}
	return nil
}

type tailModel struct {
	ctx             context.Context
	client          apiClient
	done            <-chan struct{}
	history         tailHistory
	rows, matches   []tailRow
	width, height   int
	paused, editing bool
	filter          string
	cursor          int
	detail          *tailDetail
}

type tailDetail struct {
	cancel    context.CancelFunc
	lines     []string
	top, left int
}

type tailLoaded struct {
	target *tailDetail
	lines  []string
}

type tailTick struct{}

func refreshTail() tea.Cmd {
	return tea.Tick(100*time.Millisecond, func(time.Time) tea.Msg { return tailTick{} })
}

func (m *tailModel) Init() tea.Cmd {
	return tea.Batch(refreshTail(), func() tea.Msg { <-m.done; return tea.Quit() })
}

func (m *tailModel) match() {
	m.matches = m.matches[:0]
	needle := strings.ToLower(m.filter)
	for _, r := range m.rows {
		if needle == "" || strings.Contains(strings.ToLower(r.text), needle) || strings.Contains(r.id, needle) {
			m.matches = append(m.matches, r)
		}
	}
	m.cursor = 0
}

func (m *tailModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width, m.height = msg.Width, msg.Height
	case tailTick:
		if !m.paused && m.detail == nil {
			m.rows = m.history.snapshot(m.rows[:0])
			m.match()
		}
		return m, refreshTail()
	case tailLoaded:
		if m.detail == msg.target {
			m.detail.lines = msg.lines
		}
	case tea.KeyPressMsg:
		return m, m.key(msg)
	}
	return m, nil
}

func (m *tailModel) key(k tea.KeyPressMsg) tea.Cmd {
	key := k.String()
	if key == "ctrl+c" || !m.editing && key == "q" {
		return tea.Quit
	}
	if d := m.detail; d != nil {
		switch key {
		case "esc", "backspace":
			d.cancel()
			m.detail = nil
		case "down", "j":
			d.top = min(d.top+1, max(0, len(d.lines)-m.pageSize()))
		case "up", "k":
			d.top = max(0, d.top-1)
		case "pgdown":
			d.top = min(d.top+m.pageSize(), max(0, len(d.lines)-m.pageSize()))
		case "pgup":
			d.top = max(0, d.top-m.pageSize())
		case "right":
			d.left += 12
		case "left":
			d.left = max(0, d.left-12)
		}
		return nil
	}
	if m.editing {
		switch key {
		case "esc":
			m.filter, m.editing = "", false
		case "enter":
			m.editing = false
		case "backspace":
			_, n := utf8.DecodeLastRuneInString(m.filter)
			m.filter = m.filter[:len(m.filter)-n]
		default:
			if len(m.filter)+len(k.Text) <= 128 {
				m.filter += k.Text
			}
		}
		m.match()
		return nil
	}
	switch key {
	case "/":
		m.editing = true
	case "esc":
		m.filter = ""
		m.match()
	case "space":
		m.paused = !m.paused
	case "down", "j":
		m.paused = true
		m.cursor = min(m.cursor+1, max(0, len(m.matches)-1))
	case "up", "k":
		m.paused = true
		m.cursor = max(0, m.cursor-1)
	case "enter":
		if len(m.matches) == 0 {
			return nil
		}
		id := m.matches[m.cursor].id
		if id == "" {
			m.detail = &tailDetail{
				cancel: func() {},
				lines:  []string{"trace error: span has no nonzero trace ID"},
			}
			return nil
		}
		ctx, cancel := context.WithTimeout(m.ctx, 30*time.Second)
		d := &tailDetail{cancel: cancel}
		m.detail = d
		client := m.client
		return func() tea.Msg {
			defer cancel()
			return tailLoaded{d, loadTailDetail(ctx, client, id)}
		}
	}
	return nil
}

func (m *tailModel) pageSize() int { return max(1, m.height-2) }

func (m *tailModel) View() tea.View {
	v := tea.NewView("")
	v.AltScreen = true
	if m.width < 1 || m.height < 1 {
		return v
	}
	var lines []string
	footer := "↑↓ select   / filter   space pause   enter trace   q quit"
	size := m.pageSize()
	if d := m.detail; d != nil {
		traceTitle := m.matches[m.cursor].id
		if traceTitle == "" {
			traceTitle = "-"
		}
		lines = append(lines, "sabi  /  trace "+traceTitle)
		if d.lines == nil {
			lines = append(lines, "Loading trace…")
		} else {
			for _, line := range d.lines[d.top:min(d.top+size, len(d.lines))] {
				lines = append(lines, ansi.Cut(line, d.left, d.left+m.width))
			}
		}
		footer = "esc back   ↑↓ scroll   ←→ pan   pgup/pgdn page   q quit"
	} else {
		state := "live"
		if m.paused {
			state = "paused"
			footer = "space resume   ↑↓ select   / filter   enter trace   q quit"
		}
		lines = append(lines, fmt.Sprintf("sabi  /  %s   %d of %d spans   %s", state, len(m.matches), len(m.rows), terminalText(m.filter)))
		if m.editing {
			footer = "/ " + terminalText(m.filter) + "_   enter apply   esc clear"
		}
		if len(m.rows) == 0 {
			lines = append(lines, "Waiting for spans…")
		} else if len(m.matches) == 0 {
			lines = append(lines, "No matches. Press esc to clear the filter.")
		}
		start := max(0, m.cursor-size+1)
		for i := start; i < min(len(m.matches), start+size); i++ {
			prefix := "  "
			if i == m.cursor {
				prefix = "> "
			}
			r := m.matches[i]
			line := prefix + r.text
			if r.id != "" {
				line += "  " + r.id
			}
			lines = append(lines, line)
		}
	}
	for len(lines) < m.height-1 {
		lines = append(lines, "")
	}
	lines = append(lines[:m.height-1], footer)
	for i, s := range lines {
		lines[i] = ansi.Truncate(s, m.width, "…")
	}
	v.Content = strings.Join(lines, "\n")
	return v
}
