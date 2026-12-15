package flowyard_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/secret"
)

func TestSecretsInScenarios(t *testing.T) {
	f, diags := flowyard.Parse("t.flowyard", `@flow('x')

Before Scenario:
  [SQL] executes "INSERT INTO t VALUES ('{{secret.KEY}}')" on [a]

Scenario: s
  Mock [b] [HTTP] GET /x?key={{secret.KEY}} responds 200 with { "k": ["{{secret.KEY}}"] }
  When [HTTP] POST /y inputs [a] headers { "Authorization": "Bearer {{secret.TOKEN}}" } with { "a": 1 }
  Then [a] [MONGO] query (c) { "k": "{{secret.KEY}}" }
`)
	if len(diags) > 0 {
		t.Fatal(diags)
	}
	fl := &flowyard.Flow{Name: "x", Files: []*flowyard.File{f}}
	if got := fl.Secrets(); !slices.Equal(got, []string{"KEY", "TOKEN"}) {
		t.Errorf("got %v", got)
	}
	before := fmt.Sprintf("%+v %+v", *f, *f.Scenarios[0].Stages[0].When)
	out := fl.WithSecrets(secret.Values{"KEY": `k'"&1`, "TOKEN": "t0ken"}).Files[0]
	s := out.Scenarios[0].Stages[0]
	for _, c := range []struct{ got, want string }{
		{out.BeforeScenario[0].SQL, `INSERT INTO t VALUES ('k''"&1')`},
		{s.Setup[0].Path, "/x?key=k%27%22%261"},
		{fmt.Sprint(s.Setup[0].Body), `map[k:[k'"&1]]`},
		{s.When.Headers["Authorization"], "Bearer t0ken"},
	} {
		if c.got != c.want {
			t.Errorf("got %q, want %q", c.got, c.want)
		}
	}
	if !strings.Contains(s.When.Text, "{{secret.TOKEN}}") || strings.Contains(s.Thens[0].Document, "{{") {
		t.Errorf("%q %q", s.When.Text, s.Thens[0].Document)
	}
	if after := fmt.Sprintf("%+v %+v", *f, *f.Scenarios[0].Stages[0].When); after != before {
		t.Error("the flow itself changed")
	}
}
