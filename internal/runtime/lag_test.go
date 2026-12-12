package runtime

import (
	"reflect"
	"testing"
	"time"
)

func TestLagTracker(t *testing.T) {
	start := time.Now()
	at := func(d time.Duration) time.Time { return start.Add(d) }
	part := func(commit, end int64, members bool) lagPart {
		lag := end - max(commit, 0)
		return lagPart{group: "g", topic: "t", commit: commit, end: end, lag: lag, members: members}
	}
	type poll struct {
		after time.Duration
		part  lagPart
		want  []string
	}
	for name, polls := range map[string][]poll{
		"an active group is always waited for": {
			{0, part(1, 3, true), []string{"g (2)"}},
			{time.Minute, part(1, 3, true), []string{"g (2)"}},
			{time.Minute, part(3, 3, true), []string{}},
		},
		"a group without members is given up, and stays so when messages arrive": {
			{0, part(1, 3, false), []string{"g (2)"}},
			{lagIdle, part(1, 3, false), []string{}},
			{lagIdle + time.Second, part(1, 9, false), []string{}},
		},
		"a group without members that commits is alive": {
			{0, part(1, 3, false), []string{"g (2)"}},
			{lagIdle - time.Second, part(2, 3, false), []string{"g (1)"}},
			{lagIdle + time.Second, part(2, 3, false), []string{"g (1)"}},
		},
		"an active group that starts at the latest offset never commits old messages": {
			{0, part(-1, 4, true), []string{"g (4)"}},
			{lagIdle, part(-1, 4, true), []string{}},
			{lagIdle + time.Second, part(-1, 5, true), []string{"g (5)"}}, // a new message is for it
		},
		"a group that comes back is waited for again": {
			{0, part(1, 3, false), []string{"g (2)"}},
			{lagIdle, part(1, 3, false), []string{}},
			{lagIdle + time.Second, part(1, 3, true), []string{"g (2)"}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			var tr lagTracker
			for i, p := range polls {
				if got := tr.behind([]lagPart{p.part}, at(p.after)); !reflect.DeepEqual(got, p.want) {
					t.Fatalf("poll %d: behind = %v, want %v", i, got, p.want)
				}
			}
		})
	}
}
