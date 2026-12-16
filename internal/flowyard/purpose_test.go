package flowyard_test

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
)

func TestExactlyStillInvalidAndRaw(t *testing.T) {
	f, diags := flowyard.Parse("t.flowyard", `@flow('x')

Scenario: s
  Mock [b] [HTTP] GET /y responds 200 with raw "{ broken"
  When [HTTP] POST /x inputs invalid [a] with { "n": "text" }
  Then [a] [KAFKA_MESSAGE] outputs to (t) with exactly {
    "items": {}
  }
  Then [a] [KAFKA_MESSAGE] outputs to (t)
    with { "items": { "$exactly": { "A": 1 } } }
  Then still [REDIS] key "k" with exactly { "a": 1 }
  Then still [a] [SQL] query "SELECT 1" with [{ "n": 1 }]
  When [KAFKA_MESSAGE] inputs to (t)
    headers { "kind": "x" }
    with raw "base64:AAEC"
  Then [a] [KAFKA_MESSAGE] outputs to (t) exactly 1 times with exactly { "a": 1 }
`)
	if len(diags) > 0 {
		t.Fatal(diags)
	}
	first, second := f.Scenarios[0].Stages[0], f.Scenarios[0].Stages[1]
	if b, err := first.Setup[0].RawBytes(); err != nil || string(b) != "{ broken" || !first.Setup[0].Raw {
		t.Errorf("mock = %+v", first.Setup[0])
	}
	if !first.When.Invalid || first.When.Raw || first.When.Target != "a" {
		t.Errorf("when = %+v", first.When)
	}
	if want := map[string]any{jsonmatch.Exactly: map[string]any{"items": map[string]any{}}}; !reflect.DeepEqual(first.Thens[0].Body, want) {
		t.Errorf("body = %v", first.Thens[0].Body)
	}
	if !first.Thens[2].Still || !first.Thens[3].Still || first.Thens[0].Still {
		t.Errorf("thens = %+v", first.Thens)
	}
	if b, err := second.When.RawBytes(); err != nil || string(b) != "\x00\x01\x02" || second.When.Headers["kind"] != "x" {
		t.Errorf("raw = %v, %v", second.When, err)
	}
	if st := second.Thens[0]; st.Min != 1 || st.Max != 1 || !jsonmatch.HasExactly(st.Body) {
		t.Errorf("then = %+v", st)
	}

	const when = "When [HTTP] GET /x inputs [a]\n  "
	for lines, want := range map[string]string{
		when + `Then still [a] [HTTP] responds 200`:                          "'Then still' looks at what is there",
		when + `Then still [REDIS] key "k" as $x`:                            "nothing to keep",
		when + `Then still [REDIS] key "k" with { "a": "$b" }`:               "only compare",
		when + `Then [a] [KAFKA_MESSAGE] outputs invalid to (t)`:             "'invalid' is for what Envyard sends",
		when + `Then [a] [KAFKA_MESSAGE] outputs to (t) with raw "x"`:        "'raw' is for the requests",
		`When [KAFKA_MESSAGE] inputs to (t) with exactly { "a": 1 }`:         "'exactly' compares",
		`When [KAFKA_MESSAGE] inputs to (t) with { "$exactly": {} }`:         "'exactly' compares",
		`When [KAFKA_MESSAGE] inputs to (t) with raw { "a": 1 }`:             "a text between double quotes",
		`When [KAFKA_MESSAGE] inputs to (t) with raw "base64:%%"`:            "invalid base64",
		`When [KAFKA_MESSAGE] inputs to (t) from "nope.json"`:                "file not found",
		`When [KAFKA_MESSAGE] inputs to (t) from "/etc/x.json"`:              "relative to the folder",
		`When [KAFKA_MESSAGE] inputs to (t) with { "a": 1 } from "x.json"`:   "'with' or 'from', not both",
		`Given [SQL] executes from "nope.sql" on [a]` + "\n  " + when:        "file not found",
		when + `Then [a] [SQL] executes from "x.sql" on [a]`:                 "cannot understand",
		`Given Fault [b] delays 2s from "x.json"` + "\n  " + when + "Then x": "cannot understand",
	} {
		_, diags := flowyard.Parse("t.flowyard", "@flow('x')\n\nScenario: s\n  "+lines+"\n")
		var msgs []string
		for _, d := range diags {
			msgs = append(msgs, d.Msg)
		}
		if !strings.Contains(strings.Join(msgs, "\n"), want) {
			t.Errorf("%s\n  got  %v\n  want %q", lines, msgs, want)
		}
	}
}

func write(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, text := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestBodiesAndStatementsFromFiles(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, map[string]string{"m.json": "\ufeff{ \"n\": 1.50, \"who\": \"$id\" }", "seed.sql": "INSERT INTO a VALUES (1);\nINSERT INTO a VALUES (2);\n",
		"bad.json": "{", "t.flowyard": `@flow('x')

Scenario: s
  Given [SQL] executes from "seed.sql" on [a]
  When [HTTP] GET /x inputs [a]
  Then [a] [HTTP] responds 200 with { "id": "$id" }
  When [KAFKA_MESSAGE] inputs to (t) from "m.json" headers { "k": "v" }
  Then [a] [KAFKA_MESSAGE] outputs to (t) exactly 1 times from "m.json"
`})
	f, diags := flowyard.ParseFile(filepath.Join(dir, "t.flowyard"))
	if len(diags) > 0 {
		t.Fatal(diags)
	}
	s := f.Scenarios[0]
	if st := s.Stages[0].Setup[0]; !st.Script || !strings.Contains(st.SQL, "VALUES (2)") || st.Service != "a" {
		t.Errorf("sql = %+v", st)
	}
	if st := s.Stages[1].When; st.Headers["k"] != "v" ||
		st.Body.(map[string]any)["who"] != "$id" {
		t.Errorf("message = %+v", st)
	}
	if st := s.Stages[1].Thens[0]; st.Max != 1 || !st.HasBody {
		t.Errorf("check = %+v", st)
	}
}

func TestInvalidOnPurpose(t *testing.T) {
	lw := loadAcme(t)
	for line, want := range map[string]string{
		`When [HTTP] POST /checkout inputs [gateway] with { "sku": 1 }`:                                                    "error",
		`When [HTTP] POST /checkout inputs invalid [gateway] with { "sku": 1 }`:                                            "",
		`When [HTTP] POST /checkout inputs invalid [gateway]`:                                                              "",
		`When [HTTP] POST /nowhere inputs invalid [gateway]`:                                                               "",
		`When [HTTP] POST /checkout inputs [gateway] with raw "{"`:                                                         "",
		`When [HTTP] POST /checkout inputs invalid [gateway] with { "sku": "SKU-1", "quantity": 2 }`:                       "nothing in it breaks",
		`When [HTTP] POST /checkout inputs invalid [gateway] with { "sku": 1 }` + "\n  Then [gateway] [HTTP] responds 418": "does not declare status 418",
	} {
		f, diags := flowyard.Parse("t.flowyard", "@flow('checkout')\n\nScenario: s\n  "+line+"\n")
		diags = append(diags, flowyard.Check(lw, f)...)
		got := ""
		for _, d := range diags {
			if got += d.Msg; !d.Warning {
				got += " error"
			}
		}
		if (want == "") != (got == "") || !strings.Contains(got, want) || want != "error" && strings.Contains(got, " error") {
			t.Errorf("%s\n  got %q, want %q", line, got, want)
		}
	}
}

// One scenario with a mistake does not stop the others of its file.
func TestAMistakeIsOfItsScenario(t *testing.T) {
	lw := loadAcme(t)
	load := func(text string) *flowyard.Catalog {
		dir := t.TempDir()
		write(t, dir, map[string]string{"t.flowyard": text})
		cat, err := flowyard.Load(lw, []string{dir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return cat
	}
	const text = `@flow('x')

Scenario: good
  When [HTTP] POST /checkout inputs [gateway] with { "sku": "A", "quantity": 1 }

@timeout('soon')
Scenario: a bad tag
  When [HTTP] POST /checkout inputs [gateway] with { "sku": "A", "quantity": 1 }

Scenario: bad line
  When [HTTP] POST /checkout inputs [gateway] with { "sku": "A", "quantity": 1 }
  Then nonsense

Scenario: row <path>
  When [HTTP] POST /<path> inputs [gateway] with { "sku": "A", "quantity": 1 }
  Examples:
    | path     |
    | checkout |
    | nope     |

Scenario: contract
  When [HTTP] GET /nope inputs [gateway]
`
	cat := load(text)
	var broken []string
	for _, b := range cat.Broken("x") {
		broken = append(broken, b.Scenario.Name)
		if len(b.Errors) != 1 {
			t.Errorf("%s: %q", b.Scenario.Name, b.Errors)
		}
	}
	if want := []string{"a bad tag", "bad line", "row nope", "contract"}; !reflect.DeepEqual(broken, want) {
		t.Errorf("broken = %q\n%v", broken, cat.Diagnostics)
	}
	if fl, err := cat.Get("x"); err != nil || fl.Scenarios() != 2 {
		t.Errorf("get = %v, %v", fl, err)
	}
	cat = load(strings.Replace(text, "@flow('x')", "@flow('x')\n\nBefore Flow:\n  nonsense", 1))
	if fl, err := cat.Get("x"); err == nil || len(cat.Broken("x")) != 6 {
		t.Errorf("a hook is of every scenario: %v, %v", fl, cat.Broken("x"))
	}
}
