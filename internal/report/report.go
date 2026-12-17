// Package report writes a self-contained HTML report of a `envyard test` run: per scenario, the lines
// that passed or failed and a sequence diagram of what actually happened after the trigger.
package report

import (
	"bytes"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"html/template"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/runner"
)

//go:embed report.html.tmpl
var page string

//go:embed icon-32.png
var icon []byte

// Meta describes the run.
type Meta struct {
	Workspace string
	Generated time.Time
	Modes     map[string]map[string]string // flow -> service -> mode ("real - build local", "mock - Prism"...)
}

// View is the report's data: what the HTML page shows and what `envyard ui` sends to the browser.
type View struct {
	Meta
	Icon                  string `json:"-"` // the Envyard icon, base64 (the page is self-contained)
	Total, Passed, Failed int
	Duration              string
	Flows                 []FlowView
}

// FlowView is one flow of the report.
type FlowView struct {
	Name           string
	Passed, Failed int
	Cases          []CaseView
	Versions       []VersionView
}

// VersionView is what a service ran in a flow.
type VersionView struct {
	Service string
	runner.Version
}

// Short is the start of the digest, enough to tell one image from another.
func (v VersionView) Short() string {
	hex := strings.TrimPrefix(v.Digest, "sha256:")
	return hex[:min(12, len(hex))]
}

// CaseView is one scenario: its lines, its failures and the diagram of what happened.
type CaseView struct {
	ID       string
	Name     string
	File     string
	Line     int
	OK       bool
	Duration string
	MS       int64
	Failures []string
	Logs     []runner.Log
	Steps    []runner.StepResult
	Diagram  template.HTML
	Events   []EventView
	Notes    []string
}

// EventView is one arrow of the diagram, with the request and response it carried.
type EventView struct {
	ID       string
	N        int
	Title    string
	Verdict  string
	Lines    string
	Status   string
	Stubbed  bool
	Error    string
	Request  string
	Response string

	Kind  string
	Topic string // of a message
	Where string // of a Kafka message: its partition, offset and key
	From  string
}

// Write renders the report to path.
func Write(path string, res runner.Result, meta Meta) error {
	return writeHTML(path, Build(res, meta))
}

// Build turns a run into the report's data.
func Build(res runner.Result, meta Meta) View {
	v := View{Meta: meta, Total: len(res.Cases), Passed: res.Passed, Failed: res.Failed}
	var total time.Duration
	for i, c := range res.Cases {
		total += c.Duration
		if len(v.Flows) == 0 || v.Flows[len(v.Flows)-1].Name != c.Flow {
			v.Flows = append(v.Flows, FlowView{Name: c.Flow, Versions: versions(res.Versions[c.Flow])})
		}
		f := &v.Flows[len(v.Flows)-1]
		cv := CaseView{
			ID: fmt.Sprintf("s%d", i+1), Name: c.Name, File: c.File, Line: c.Line, OK: len(c.Failures) == 0,
			Duration: c.Duration.Round(time.Millisecond).String(), MS: c.Duration.Milliseconds(),
			Failures: c.Failures, Steps: c.Steps, Logs: c.Logs, Notes: c.Notes,
		}
		if cv.OK {
			f.Passed++
		} else {
			f.Failed++
		}
		for n, e := range c.Events {
			ev := EventView{ID: fmt.Sprintf("%s-e%d", cv.ID, n+1), N: n + 1, Verdict: string(e.Verdict),
				Stubbed: e.Stubbed, Error: e.Error, Request: pretty(e.Request), Response: pretty(e.Response), Kind: e.Kind, Topic: e.Topic, From: e.From}
			if e.Kind == "http" {
				ev.Title = fmt.Sprintf("%s → %s  %s %s", e.From, e.To, e.Method, e.Path)
				ev.Status = fmt.Sprint(e.Status)
			} else {
				ev.Title = fmt.Sprintf("%s → %s  message", e.From, e.To)
				if e.Kind == "kafka" {
					ev.Where = fmt.Sprintf("partition %d, offset %d", e.Partition, e.Offset)
					if e.Key != "" {
						ev.Where += ", key " + clip(e.Key, 80)
					}
				}
			}
			var lines []string
			for _, l := range e.Lines {
				lines = append(lines, fmt.Sprint(l))
			}
			ev.Lines = strings.Join(lines, ", ")
			cv.Events = append(cv.Events, ev)
		}
		cv.Diagram = diagram(cv.ID, c.Events, meta.Modes[c.Flow])
		f.Cases = append(f.Cases, cv)
	}
	v.Duration = total.Round(time.Millisecond).String()
	return v
}

func versions(of map[string]runner.Version) []VersionView {
	out := []VersionView{}
	for name, v := range of {
		out = append(out, VersionView{name, v})
	}
	slices.SortFunc(out, func(a, b VersionView) int { return strings.Compare(a.Service, b.Service) })
	return out
}

func writeHTML(path string, v View) error {
	v.Icon = base64.StdEncoding.EncodeToString(icon)
	t, err := template.New("report").Funcs(template.FuncMap{"base": filepath.Base}).Parse(page)
	if err != nil {
		return err
	}
	var buf bytes.Buffer
	if err := t.Execute(&buf, v); err != nil {
		return err
	}
	if dir := filepath.Dir(path); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	return os.WriteFile(path, buf.Bytes(), 0o644)
}

// pretty indents JSON and says how big what is not text is; anything else is returned as is.
func pretty(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	if enc, ok := strings.CutPrefix(s, agentapi.BinaryPrefix); ok {
		if b, err := base64.StdEncoding.DecodeString(enc); err == nil {
			return fmt.Sprintf("binary, %d bytes\n%s", len(b), clip(s, 400))
		}
	}
	var out bytes.Buffer
	if json.Indent(&out, []byte(s), "", "  ") == nil {
		return out.String()
	}
	return s
}

const (
	laneW   = 168
	left    = 24
	headH   = 52
	rowH    = 38
	padBot  = 18
	boxW    = 140
	boxH    = 36
	selfW   = 36
	maxText = 34
)

// diagram draws one lane per participant (Envyard, services in order of appearance, then topics) and one
// arrow per event, colored by verdict. Each arrow links to the event's details.
func diagram(caseID string, evs []runner.Event, modes map[string]string) template.HTML {
	if len(evs) == 0 {
		return template.HTML(`<p class="muted">Nothing was recorded after the trigger.</p>`)
	}
	lanes := lanesOf(evs)
	x := map[string]int{}
	for i, l := range lanes {
		x[l] = left + boxW/2 + i*laneW
	}
	width := left*2 + boxW + (len(lanes)-1)*laneW + selfW
	height := headH + len(evs)*rowH + padBot

	var b strings.Builder
	fmt.Fprintf(&b, `<svg class="seq" viewBox="0 0 %d %d" width="%d" height="%d" role="img" aria-label="sequence diagram">`,
		width, height, width, height)
	b.WriteString(`<defs>`)
	for _, v := range []string{"trigger", "verified", "forbidden", "unverified"} {
		fmt.Fprintf(&b, `<marker id="%s-%s" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0,0L10,5L0,10z" class="head %s"/></marker>`, caseID, v, v)
	}
	b.WriteString(`</defs>`)
	for _, l := range lanes {
		drawLane(&b, l, x[l], height, modes[l])
	}
	for i, e := range evs {
		drawEvent(&b, caseID, i, e, x[e.From], x[e.To])
	}
	b.WriteString(`</svg>`)
	return template.HTML(b.String())
}

// lanesOf are Envyard, then who sends or receives HTTP and who publishes, then the topics.
func lanesOf(evs []runner.Event) []string {
	lanes := []string{runner.Envyard}
	add := func(n string) {
		if !slices.Contains(lanes, n) {
			lanes = append(lanes, n)
		}
	}
	for _, e := range evs {
		add(e.From)
		if e.Kind == "http" {
			add(e.To)
		}
	}
	for _, e := range evs {
		add(e.To)
	}
	return lanes
}

func drawLane(b *strings.Builder, l string, cx, height int, mode string) {
	topic := strings.HasPrefix(l, "(")
	cls := "lane"
	if topic {
		cls = "lane topic"
	} else if l == runner.Envyard {
		cls = "lane by"
	}
	fmt.Fprintf(b, `<line x1="%d" y1="%d" x2="%d" y2="%d" class="life"/>`, cx, headH-8, cx, height-6)
	fmt.Fprintf(b, `<g class="%s"><rect x="%d" y="6" width="%d" height="%d" rx="%d"/>`, cls, cx-boxW/2, boxW, boxH, map[bool]int{true: 18, false: 6}[topic])
	if mode != "" {
		fmt.Fprintf(b, `<text x="%d" y="22" class="name">%s</text><text x="%d" y="35" class="mode">%s</text></g>`,
			cx, esc(clip(l, 20)), cx, esc(clip(mode, 24)))
	} else {
		fmt.Fprintf(b, `<text x="%d" y="29" class="name">%s</text></g>`, cx, esc(clip(l, 20)))
	}
}

func drawEvent(b *strings.Builder, caseID string, i int, e runner.Event, x1, x2 int) {
	y := headH + i*rowH + rowH/2 + 6
	v := string(e.Verdict)
	label := eventLabel(e)
	status := statusOf(e)
	n := fmt.Sprintf("%d. ", i+1)
	fmt.Fprintf(b, `<a href="#%s-e%d"><g class="ev %s">`, caseID, i+1, v)
	fmt.Fprintf(b, `<title>%s</title>`, esc(fmt.Sprintf("%s → %s %s", e.From, e.To, label)))
	if x1 == x2 { // a service calling itself
		fmt.Fprintf(b, `<path d="M%d,%d h%d v12 h-%d" class="arrow %s" marker-end="url(#%s-%s)"/>`, x1, y-6, selfW, selfW, v, caseID, v)
		fmt.Fprintf(b, `<text x="%d" y="%d" class="label" text-anchor="start">%s%s</text>`, x1+selfW+6, y, esc(clip(n+label, maxText)), status)
	} else {
		dash := ""
		if e.Kind != "http" {
			dash = ` stroke-dasharray="6 4"`
		}
		fmt.Fprintf(b, `<line x1="%d" y1="%d" x2="%d" y2="%d" class="arrow %s"%s marker-end="url(#%s-%s)"/>`, x1, y, x2, y, v, dash, caseID, v)
		fmt.Fprintf(b, `<text x="%d" y="%d" class="label">%s%s</text>`, (x1+x2)/2, y-6, esc(clip(n+label, maxText)), status)
	}
	b.WriteString(`</g></a>`)
}

func eventLabel(e runner.Event) string {
	switch {
	case e.Kind == "s3":
		return "object " + e.Path
	case e.Topic != "" && e.Stubbed:
		return "message (mock)"
	case e.Topic != "":
		return "message"
	}
	return e.Method + " " + e.Path
}

// statusOf goes after the label of an HTTP call, colored when it is an error.
func statusOf(e runner.Event) string {
	if e.Kind != "http" {
		return ""
	}
	cls := "status"
	if e.Status >= 400 || e.Status == 0 {
		cls += " err"
	}
	st := fmt.Sprint(e.Status)
	if e.Stubbed {
		st += " mock"
	}
	return fmt.Sprintf(` <tspan class="%s">→ %s</tspan>`, cls, esc(st))
}

func clip(s string, n int) string {
	r := []rune(s)
	if len(r) > n {
		return string(r[:n-1]) + "…"
	}
	return s
}

func esc(s string) string { return template.HTMLEscapeString(s) }
