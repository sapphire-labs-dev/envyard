package execx

import (
	"encoding/json"
	"strings"
	"testing"
)

func itemOf(t *testing.T, text string) item {
	t.Helper()
	var i item
	if err := json.Unmarshal([]byte(text), &i); err != nil {
		t.Fatal(err)
	}
	return i
}

func TestWhyAPodIsNotReady(t *testing.T) {
	for _, c := range []struct {
		status, want string
		final, stuck bool
		restarts     int
	}{
		{`{"containerStatuses":[{"state":{"running":{}}}]}`, "", false, false, 0},
		{`{"containerStatuses":[{"state":{"waiting":{"reason":"ContainerCreating"}}}]}`, "", false, false, 0},
		{`{"containerStatuses":[{"restartCount":4,"state":{"waiting":{"reason":"CrashLoopBackOff"}},"lastState":{"terminated":{"reason":"Error","exitCode":1}}}]}`,
			"it ended with exit code 1 and was started again 4 time(s)", false, false, 4},
		{`{"containerStatuses":[{"restartCount":4,"state":{"running":{}},"lastState":{"terminated":{"reason":"Error","exitCode":1}}}]}`,
			"exit code 1", false, false, 0}, // it runs now: it may work this time
		{`{"containerStatuses":[{"restartCount":1,"state":{"terminated":{"reason":"OOMKilled","exitCode":137}}}]}`,
			"more memory than its limit", false, false, 1},
		{`{"containerStatuses":[{"state":{"waiting":{"reason":"ImagePullBackOff","message":"not found"}}}]}`,
			"its image cannot be pulled: not found", false, true, 0},
		{`{"containerStatuses":[{"state":{"waiting":{"reason":"RunContainerError","message":"no such file"}}}]}`,
			"RunContainerError: no such file", true, false, 0},
		{`{"conditions":[{"type":"PodScheduled","status":"False","reason":"Unschedulable","message":"Insufficient memory"}]}`,
			"no room for it in the cluster: Insufficient memory", false, true, 0},
	} {
		p := problemOf(itemOf(t, `{"kind":"Pod","status":`+c.status+`}`))
		if (c.want == "") != (p.what == "") || !strings.Contains(p.what, c.want) || p.final != c.final || p.stuck != c.stuck || p.restarts != c.restarts {
			t.Errorf("%s\n  got %+v", c.status, p)
		}
	}
}

func TestNewestPod(t *testing.T) {
	pod := func(name, app, created, deleted string) item {
		return itemOf(t, `{"kind":"Pod","metadata":{"name":"`+name+`","labels":{"app.kubernetes.io/name":"`+app+`"},"creationTimestamp":"`+
			created+`","deletionTimestamp":"`+deleted+`"}}`)
	}
	items := []item{pod("new", "a", "2026-12-14T10:00:02Z", ""), pod("old", "a", "2026-12-14T10:00:01Z", ""),
		pod("stopping", "a", "2026-12-14T10:00:03Z", "2026-12-14T10:00:04Z"), pod("other", "b", "2026-12-14T10:00:05Z", "")}
	if p, ok := podOf("a", items); !ok || p.Metadata.Name != "new" {
		t.Errorf("got %q", p.Metadata.Name)
	}
	if _, ok := podOf("c", items); ok {
		t.Error("there is no pod of c")
	}
}

func TestEndOfALog(t *testing.T) {
	log := "one\ntwo\nException: a\n\tat java.base/x.Y.z(Unknown Source) ~[na:na]\n\t... 21 common frames omitted\nCaused by: b\n\tat a.B.c(B.java:1)\n\t... 3 more"
	if got, want := endOf(log, 3), "two\nException: a\nCaused by: b"; got != want {
		t.Errorf("got %q", got)
	}
	if got := endOf("", 3); got != "" {
		t.Errorf("got %q", got)
	}
	if got := endOf(strings.Repeat("x", 2*maxLog), 3); len(got) != maxLog+3 {
		t.Errorf("%d bytes", len(got))
	}
}

func TestReadyDeployment(t *testing.T) {
	for status, want := range map[string]bool{
		`{"observedGeneration":2,"replicas":1,"updatedReplicas":1,"availableReplicas":1}`: true,
		`{"observedGeneration":1,"replicas":1,"updatedReplicas":1,"availableReplicas":1}`: false, // of what was there before
		`{"observedGeneration":2,"replicas":2,"updatedReplicas":1,"availableReplicas":2}`: false, // the old pod is still there
		`{"observedGeneration":2,"replicas":1,"updatedReplicas":1}`:                       false,
		`{"observedGeneration":2}`: false,
	} {
		if got := ready(itemOf(t, `{"kind":"Deployment","metadata":{"generation":2},"status":`+status+`}`)); got != want {
			t.Errorf("%s: %v", status, got)
		}
	}
}
