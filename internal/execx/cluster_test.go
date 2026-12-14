package execx

import "testing"

// Without an answer from kind, the cluster may well be there: 'down' must not say that there is nothing to do.
func TestNotKnowingIsNotAbsence(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	if exists, err := (Cluster{Name: "x"}).Exists(t.Context()); err == nil {
		t.Errorf("exists = %v, without an error", exists)
	}
}
