package runtime

import (
	"fmt"
	"sort"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
)

// lagIdle is how long a partition that may have no reader is given before a reset stops waiting for it.
// It is longer than the 5s between automatic commits of the usual Kafka clients.
const lagIdle = 6 * time.Second

// lagPart is what a consumer group still has to read of a partition.
type lagPart struct {
	group     string
	topic     string
	partition int32
	commit    int64 // -1: the group never committed here
	end       int64
	lag       int64
	members   bool // the group has active members
}

type lagKey struct {
	group, topic string
	partition    int32
}

type lagMark struct {
	commit, end int64
	since       time.Time
}

// lagTracker decides which lag a reset waits for. Lag that nobody is going to consume would block it forever:
//
//   - a group without members, left by a service that is gone or that names its group after the instance.
//     It may also be a consumer that assigns its own partitions (Kafka lists no members for those);
//   - a partition the group never committed: a consumer that starts at the latest offset ignores what was
//     there before, and only commits after the next message.
//
// Both are waited for while they make progress, and given up after lagIdle without any. It remembers them,
// so only the first reset pays for that.
type lagTracker struct {
	seen map[lagKey]lagMark
}

// behind returns the groups worth waiting for and their lag, sorted.
func (t *lagTracker) behind(parts []lagPart, now time.Time) []string {
	if t.seen == nil {
		t.seen = map[lagKey]lagMark{}
	}
	total := map[string]int64{}
	for _, p := range parts {
		k := lagKey{p.group, p.topic, p.partition}
		if p.lag <= 0 || (p.members && p.commit >= 0) {
			delete(t.seen, k)
			if p.lag > 0 {
				total[p.group] += p.lag
			}
			continue
		}
		m, ok := t.seen[k]
		// New messages say nothing about a group without members; with members, they are to be consumed.
		if !ok || m.commit != p.commit || (p.members && m.end != p.end) {
			m = lagMark{commit: p.commit, end: p.end, since: now}
			t.seen[k] = m
		}
		if now.Sub(m.since) < lagIdle {
			total[p.group] += p.lag
		}
	}
	out := make([]string, 0, len(total))
	for g, n := range total {
		out = append(out, fmt.Sprintf("%s (%d)", g, n))
	}
	sort.Strings(out)
	return out
}

func lagParts(lags kadm.DescribedGroupLags) []lagPart {
	var out []lagPart
	for _, g := range lags {
		if g.Error() != nil {
			continue
		}
		for _, l := range g.Lag.Sorted() {
			out = append(out, lagPart{group: g.Group, topic: l.Topic, partition: l.Partition,
				commit: l.Commit.At, end: l.End.Offset, lag: l.Lag, members: len(g.Members) > 0})
		}
	}
	return out
}
