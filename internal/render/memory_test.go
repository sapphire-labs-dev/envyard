package render

import (
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/k8s"
)

func TestMemory(t *testing.T) {
	for text, want := range map[string]int64{"512Mi": 512 << 20, "1.5Gi": 3 << 29, "16280000Ki": 16280000 << 10, "100M": 1e8, "7": 7, "x": 0, "-1Gi": 0} {
		if got, _ := Bytes(text); got != want {
			t.Errorf("%s: %d, want %d", text, got, want)
		}
	}
	c := k8s.Object{"name": "a", "resources": k8s.Resources("256Mi", "")}
	objs := []k8s.Object{k8s.Deployment("a", "service", "a", c, nil, nil), k8s.Deployment("b", "service", "b", c, nil, nil), k8s.Service("a", "service", "a", 1, 1, 0)}
	if got := Memory(objs); got != 512<<20 {
		t.Error(got)
	}
}
