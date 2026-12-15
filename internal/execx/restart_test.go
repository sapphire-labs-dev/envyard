package execx

import (
	"encoding/json"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/k8s"
)

func TestRestartChangesTheVariablesAndGivesThemBack(t *testing.T) {
	const before = `{"metadata":{"name":"a"},"spec":{"template":{"spec":{"containers":[{"name":"a","env":[{"name":"X","value":"1"},{"name":"Y","value":"2"},{"name":"S","valueFrom":{"secretKeyRef":{"name":"s","key":"k"}}}]}]}}}}`
	var d k8s.Object
	if err := json.Unmarshal([]byte(before), &d); err != nil {
		t.Fatal(err)
	}
	env := func() string {
		c, _ := containerOf(d)
		b, _ := json.Marshal(c["env"])
		return string(b)
	}
	original := env()
	three, four := "3", "4"
	for _, change := range []map[string]*string{{"X": &three, "Y": nil}, {"Z": &four}, nil} {
		if err := changeEnv(d, change); err != nil {
			t.Fatal(err)
		}
	}
	if want := `[{"name":"S","valueFrom":{"secretKeyRef":{"key":"k","name":"s"}}},{"name":"X","value":"3"},{"name":"Z","value":"4"}]`; env() != want {
		t.Errorf("env = %s", env())
	}
	if !restoreEnv(d) || env() != original {
		t.Errorf("restored env = %s", env())
	}
	if restoreEnv(d) {
		t.Error("there is nothing more to give back")
	}
}
