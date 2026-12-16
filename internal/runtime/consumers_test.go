package runtime

import (
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
)

func TestPendingConsumers(t *testing.T) {
	pods := []pod{{ip: "1", service: "a"}, {ip: "9", service: "a", stopping: true}, {ip: "5", service: "b"}}
	m := func(ip string, parts ...int32) member {
		return member{ip: ip, assigned: map[string][]int32{"z": parts}}
	}
	stable := func(members ...member) []group { return []group{{stable: true, members: members}} }
	for name, tc := range map[string]struct {
		groups     []group
		partitions int
		want       string // "" = ready
	}{
		"it has every partition":             {stable(m("1", 0, 1, 2)), 3, ""},
		"one member per consumer thread":     {stable(m("1", 0), m("1", 1)), 2, ""},
		"it did not join":                    {nil, 1, "not reading"},
		"rebalancing":                        {[]group{{members: []member{m("1", 0)}}}, 1, "not reading"},
		"a partition is with nobody yet":     {stable(m("1", 0)), 2, "not reading"},
		"a partition is with a dead member":  {stable(m("1", 0), m("7", 1)), 2, "not reading"},
		"a partition is with a stopping pod": {stable(m("1"), m("9", 0)), 1, "not reading"},
		"another service reads it":           {stable(m("5", 0)), 1, "not reading"},
		"no topic":                           {nil, 0, "does not exist"},
	} {
		t.Run(name, func(t *testing.T) {
			got := strings.Join(pendingConsumers([]agentapi.Consumer{{Service: "a", Topic: "z"}}, pods, tc.groups, map[string]int{"z": tc.partitions}), "; ")
			if (tc.want == "") != (got == "") || !strings.Contains(got, tc.want) {
				t.Errorf("pending = %q, want %q", got, tc.want)
			}
		})
	}
	if got := pendingConsumers([]agentapi.Consumer{{Service: "gone", Topic: "z"}}, pods, nil, map[string]int{"z": 1}); len(got) != 1 || !strings.Contains(got[0], "no running pod") {
		t.Errorf("pending = %v", got)
	}
}

// Kafka answers a topic once, and its client takes the missing answers for an error.
func TestTopicsOfConsumersAreAskedOnce(t *testing.T) {
	got := topicsOf([]agentapi.Consumer{{Service: "b", Topic: "z"}, {Service: "c", Topic: "z"}, {Service: "c", Topic: "a"}})
	if strings.Join(got, ",") != "a,z" {
		t.Errorf("topics = %v", got)
	}
}

func TestMembersOfPodsThatAreGone(t *testing.T) {
	pods := []pod{{ip: "10.0.0.1", service: "a"}, {ip: "10.0.0.2", service: "b", stopping: true}}
	groups := []group{{name: "g", members: []member{{id: "old", ip: "10.0.0.9"}, {id: "new", ip: "10.0.0.1"}, {id: "stopping", ip: "10.0.0.2"}}},
		{name: "unknown", members: []member{{id: "x", ip: ""}, {id: "y", ip: "127.0.0.1"}}}}
	got := gone(groups, pods)
	if len(got) != 1 || len(got["g"]) != 1 || got["g"][0] != "old" {
		t.Errorf("got %v", got)
	}
}
