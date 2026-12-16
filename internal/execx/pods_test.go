package execx

import (
	"encoding/json"
	"testing"
)

func TestPodState(t *testing.T) {
	for text, want := range map[string]Pod{
		`{"metadata":{"name":"a-1","labels":{"app":"a"}},"status":{"phase":"Running","containerStatuses":[{"image":"a:1","ready":true,"restartCount":0,"state":{"running":{"startedAt":"2026-01-01T00:00:00Z"}}}]}}`: {
			Name: "a-1", Image: "a:1", Ready: true, State: "Running"},
		`{"metadata":{"name":"b-1"},"status":{"phase":"Running","containerStatuses":[{"image":"b:1","ready":false,"restartCount":3,"state":{"waiting":{"reason":"CrashLoopBackOff"}},"lastState":{"terminated":{"reason":"OOMKilled","exitCode":137}}}]}}`: {
			Name: "b-1", Image: "b:1", State: "CrashLoopBackOff", Restarts: 3, LastEnd: "OOMKilled (exit code 137)"},
		`{"metadata":{"name":"c-1"},"status":{"phase":"Pending"}}`: {Name: "c-1", State: "Pending"},
	} {
		var i podItem
		if err := json.Unmarshal([]byte(text), &i); err != nil {
			t.Fatal(err)
		}
		got := i.state()
		if got.Name != want.Name || got.Image != want.Image || got.Ready != want.Ready || got.State != want.State || got.Restarts != want.Restarts || got.LastEnd != want.LastEnd {
			t.Errorf("got %+v, want %+v", got, want)
		}
	}
}
