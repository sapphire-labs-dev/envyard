package engine

import (
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/k8s"
)

func TestWhatStaysBetweenRuns(t *testing.T) {
	want := k8s.NamespaceObject("envyard", "orders", "s1")
	for _, c := range []struct{ flow, shape, why string }{
		{"", "", ""},
		{"orders", "s1", ""},
		{"orders", "s2", "from scratch"},
		{"orders", "", "from scratch"}, // deployed by an older envyard
		{"checkout", "s1", "flow 'checkout' is active"},
	} {
		if got := replaces(c.flow, c.shape, want); (got == "") != (c.why == "") || !strings.Contains(got, c.why) {
			t.Errorf("%s/%s: %q", c.flow, c.shape, got)
		}
	}
}
