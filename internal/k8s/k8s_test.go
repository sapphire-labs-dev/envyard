package k8s

import (
	"reflect"
	"testing"
)

func TestResources(t *testing.T) {
	for _, c := range []struct {
		cpu     string
		req     string
		limited bool
	}{{"", "50m", false}, {"2000m", "50m", true}, {"2", "50m", true}, {"20m", "20m", true}} {
		r := Resources("512Mi", c.cpu)
		req, lim := r["requests"].(Object), r["limits"].(Object)
		if _, has := lim["cpu"]; has != c.limited || !reflect.DeepEqual(req, Object{"memory": "256Mi", "cpu": c.req}) {
			t.Errorf("%q: %v", c.cpu, r)
		}
	}
}
