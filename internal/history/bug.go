package history

import (
	"fmt"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/report"
)

// Bug is a scenario of a run as a bug report, in Markdown. False: the run does not have it. Without a key, it is the first
// one that failed.
func (r *Run) Bug(key string) (string, bool) {
	if r.Report == nil {
		return "", false
	}
	for _, f := range r.Report.Flows {
		for _, c := range f.Cases {
			if k := c.File + "::" + c.Name; k == key || (key == "" && !c.OK) {
				return r.bug(f, c), true
			}
		}
	}
	return "", false
}

func (r *Run) bug(f report.FlowView, c report.CaseView) string {
	var b strings.Builder
	title := "fails"
	if c.OK {
		title = "passed"
	}
	fmt.Fprintf(&b, "# %s %s\n\n", c.Name, title)
	fmt.Fprintf(&b, "Flow `%s`, `%s:%d`, run on %s, took %s.\n", f.Name, c.File, c.Line, r.Started.Format("2006-01-02 15:04:05 -0700"), c.Duration)
	if len(c.Failures) > 0 {
		b.WriteString("\n## What went wrong\n\n")
		b.WriteString(fence(strings.Join(c.Failures, "\n"), ""))
	}
	if len(c.Steps) > 0 {
		var steps strings.Builder
		for _, s := range c.Steps {
			mark := "ok  "
			if s.Skipped {
				mark = "-   "
			} else if !s.OK {
				mark = "FAIL"
			}
			fmt.Fprintf(&steps, "%s %4d  %s\n", mark, s.Line, s.Text)
		}
		b.WriteString("\n## Steps\n\n" + fence(steps.String(), ""))
	}
	if n := len(c.Events); n > 0 {
		b.WriteString("\n## Last exchanges\n")
		for _, e := range c.Events[max(0, n-3):] {
			fmt.Fprintf(&b, "\n**%d. %s", e.N, e.Title)
			if e.Status != "" {
				b.WriteString(" → " + e.Status)
			}
			b.WriteString("**\n\n")
			for _, body := range []string{e.Error, e.Request, e.Response} {
				if body != "" {
					b.WriteString(fence(cut(body, 2000), "") + "\n")
				}
			}
		}
	}
	if len(f.Versions) > 0 {
		b.WriteString("\n## Versions\n\n| Service | Image | Digest |\n|---|---|---|\n")
		for _, v := range f.Versions {
			fmt.Fprintf(&b, "| %s | `%s` | `%s` |\n", v.Service, v.Image, v.Short())
		}
	}
	b.WriteString("\n## Run it again\n\n" + fence(r.Request.Command(f.Name, c.Name), "sh"))
	return b.String()
}

// fence is a block of code, whatever the text has.
func fence(text, lang string) string {
	marks := "```"
	for strings.Contains(text, marks) {
		marks += "`"
	}
	return marks + lang + "\n" + strings.TrimRight(text, "\n") + "\n" + marks + "\n"
}

func cut(s string, limit int) string {
	if len(s) > limit {
		return strings.ToValidUTF8(s[:limit], "") + "..."
	}
	return s
}

// Command is how to run a scenario of the request again.
func (q Request) Command(flow, scenario string) string {
	args := []string{"envyard", "test"}
	if q.Together {
		args = append(args, "--together")
	} else {
		args = append(args, "--flow", quote(flow))
	}
	args = append(args, "--scenario", quote(scenario))
	for _, l := range []struct {
		flag   string
		values []string
	}{{"--local", q.Local}, {"--with", q.With}, {"--mock", q.Mock}} {
		for _, v := range l.values {
			args = append(args, l.flag, quote(v))
		}
	}
	for _, m := range []struct {
		flag   string
		values map[string]string
	}{{"--tag", q.Tags}, {"--ref", q.Refs}} {
		for _, k := range model.SortedKeys(m.values) {
			v := m.values[k]
			if k != "" {
				v = k + "=" + v
			}
			args = append(args, m.flag, quote(v))
		}
	}
	if q.Reset {
		args = append(args, "--reset")
	}
	return strings.Join(args, " ")
}

func quote(s string) string {
	if s != "" && !strings.ContainsFunc(s, func(r rune) bool {
		return !strings.ContainsRune("-_./=:@", r) && (r < '0' || r > '9') && (r < 'a' || r > 'z') && (r < 'A' || r > 'Z')
	}) {
		return s
	}
	return `"` + strings.ReplaceAll(s, `"`, `\"`) + `"`
}
