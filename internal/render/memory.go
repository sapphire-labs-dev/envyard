package render

import (
	"strconv"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/k8s"
)

// Memory is the sum of the memory limits of the pods, in bytes.
func Memory(objs []k8s.Object) int64 {
	total := int64(0)
	for _, o := range objs {
		if k8s.Kind(o) != "Deployment" {
			continue
		}
		containers, _ := k8s.Pod(o)["containers"].([]any)
		for _, c := range containers {
			if c, ok := c.(k8s.Object); ok {
				r, _ := c["resources"].(k8s.Object)
				limits, _ := r["limits"].(k8s.Object)
				text, _ := limits["memory"].(string)
				n, _ := Bytes(text)
				total += n
			}
		}
	}
	return total
}

var units = []struct {
	suffix string
	bytes  float64
}{{"Ki", 1 << 10}, {"Mi", 1 << 20}, {"Gi", 1 << 30}, {"Ti", 1 << 40}, {"k", 1e3}, {"M", 1e6}, {"G", 1e9}, {"T", 1e12}, {"", 1}}

// Bytes reads an amount of memory as Kubernetes writes it: 512Mi, 1.5Gi.
func Bytes(quantity string) (int64, bool) {
	for _, u := range units {
		number, ok := strings.CutSuffix(quantity, u.suffix)
		if !ok {
			continue
		}
		n, err := strconv.ParseFloat(number, 64)
		if err != nil || n < 0 {
			return 0, false
		}
		return int64(n * u.bytes), true
	}
	return 0, false
}
