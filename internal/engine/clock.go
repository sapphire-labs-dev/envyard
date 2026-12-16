package engine

import (
	"fmt"
	"strings"
	"time"
)

// clock is where the time of a run goes. Each phase ends when the next one starts.
type clock struct {
	names []string // in order
	spent map[string]time.Duration
	now   string
	since time.Time
	start time.Time
}

// phase starts a phase. One with the same name as before adds to it; "" is the end of the last one.
func (c *clock) phase(name string) {
	now := time.Now()
	if c.start.IsZero() {
		c.start, c.spent = now, map[string]time.Duration{}
	}
	if c.now != "" {
		c.spent[c.now] += now.Sub(c.since)
	}
	if _, known := c.spent[name]; !known && name != "" {
		c.names, c.spent[name] = append(c.names, name), 0
	}
	c.now, c.since = name, now
}

// String has the phases that took something, the first one first.
func (c *clock) String() string {
	var parts []string
	for _, n := range c.names {
		if d := c.spent[n]; d >= 100*time.Millisecond {
			parts = append(parts, fmt.Sprintf("%s %.1fs", n, d.Seconds()))
		}
	}
	if len(parts) == 0 {
		return ""
	}
	return fmt.Sprintf("time: %.1fs (%s)", time.Since(c.start).Seconds(), strings.Join(parts, ", "))
}
