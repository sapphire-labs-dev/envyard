package render_test

import (
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/render"
)

func TestSecretsAreNotInTheManifests(t *testing.T) {
	c := k8s.Object{"name": "a", "env": k8s.EnvList(map[string]string{"AUTH": "Bearer {{secret.TOKEN}}", "PLAIN": "1"})}
	d := k8s.Deployment("a", "service", "a", c, nil, map[string]string{"x": "y"})
	got := render.TakeSecrets([]k8s.Object{d, k8s.Service("a", "service", "a", 1, 1, 0)}, "42")
	if len(got) != 1 || got["a.AUTH"] != "Bearer {{secret.TOKEN}}" {
		t.Errorf("got %v", got)
	}
	y, err := k8s.ToYAML([]k8s.Object{d})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"key: a.AUTH", "name: envyard-secrets", "envyard.io/secrets: \"42\"", "x: \"y\"", "value: \"1\""} {
		if !strings.Contains(y, want) {
			t.Errorf("%q is not in\n%s", want, y)
		}
	}
	if strings.Contains(y, "Bearer") {
		t.Errorf("the template is in\n%s", y)
	}
}
