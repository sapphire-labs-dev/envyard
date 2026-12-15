package flowyard

import (
	"slices"
	"strings"
)

// source is a line to parse. Those of a scenario with Examples are there once for each row, with its values.
type source struct {
	text string
	line int // in the file
	row  int // line of the row of Examples; 0: none
}

// expand repeats the scenarios that have a table, which goes after "Examples:" at the end of the scenario.
func (p *parser) expand(lines []string) []source {
	var out []source
	plain := func(from, to int) {
		for i := from; i < to; i++ {
			out = append(out, source{text: lines[i], line: i + 1})
		}
	}
	start, tags := -1, -1 // of the scenario that is being read, and of the tags right above the next one
	done := 0
	for i := 0; i < len(lines); i++ {
		text := strings.TrimSpace(lines[i])
		switch {
		case text == "Examples:" && start >= 0:
			end := i + 1
			for end < len(lines) && tableLine(lines[end]) {
				end++
			}
			plain(done, start)
			out = append(out, p.rows(lines, start, i, end)...)
			out = append(out, source{line: end}) // what comes next is not of the last row
			done, start, i = end, -1, end-1
		case text == "Examples:":
			p.errAt(i+1, "'Examples:' goes at the end of a scenario")
			plain(done, i)
			done = i + 1
		case strings.HasPrefix(text, "Scenario:"):
			start = i
			if tags >= 0 {
				start = tags
			}
			tags = -1
		case strings.HasPrefix(text, "@"):
			if tags < 0 {
				tags = i
			}
		default:
			tags = -1
		}
	}
	plain(done, len(lines))
	return out
}

func tableLine(line string) bool {
	t := strings.TrimSpace(line)
	return t == "" || strings.HasPrefix(t, "|") || strings.HasPrefix(t, "#")
}

// rows repeats the lines of a scenario, [from, table), for each row of the table that follows, until to.
func (p *parser) rows(lines []string, from, table, to int) []source {
	var names []string
	var out []source
	n := 0
	for i := table + 1; i < to; i++ {
		if !strings.HasPrefix(strings.TrimSpace(lines[i]), "|") {
			continue
		}
		cells := cellsOf(lines[i])
		if names == nil {
			names = cells
			continue
		}
		if len(cells) != len(names) {
			p.errAt(i+1, "this row has %d value(s) and the table has %d column(s)", len(cells), len(names))
			continue
		}
		n++
		var values []string
		for c, name := range names {
			values = append(values, "<"+name+">", cells[c])
		}
		fill := strings.NewReplacer(values...)
		for l := from; l < table; l++ {
			text := fill.Replace(lines[l])
			if text == lines[l] && strings.HasPrefix(strings.TrimSpace(text), "Scenario:") {
				text += " (" + strings.Join(cells, ", ") + ")" // each one has its own name
			}
			out = append(out, source{text: text, line: l + 1, row: i + 1})
		}
	}
	if n == 0 {
		p.errAt(table+1, "Examples needs a table: a line with the names, | id | name |, and one for each time the scenario runs")
		for l := from; l < table; l++ {
			out = append(out, source{text: lines[l], line: l + 1})
		}
	}
	return out
}

// cellsOf splits "| a | b |". A \| is a | of the value.
func cellsOf(line string) []string {
	const bar = "\x00"
	t := strings.ReplaceAll(strings.TrimSpace(line), `\|`, bar)
	cells := strings.Split(strings.TrimSuffix(strings.TrimPrefix(t, "|"), "|"), "|")
	for i, c := range cells {
		cells[i] = strings.ReplaceAll(strings.TrimSpace(c), bar, "|")
	}
	return slices.Clip(cells)
}
