package secret

import (
	"encoding/base64"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// home gives the test its own home folder, with this secrets file.
func home(t *testing.T, file string) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	t.Setenv("USERPROFILE", dir)
	if file == "" {
		return
	}
	if err := os.MkdirAll(filepath.Join(dir, ".envyard"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".envyard", "secrets.env"), []byte(file), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestNames(t *testing.T) {
	got := Names("Bearer {{secret.TOKEN}}", "{{ secret.A_1 }}:{{secret.TOKEN}}", "{{host}}", "{{secret.}}")
	if !slices.Equal(got, []string{"A_1", "TOKEN"}) {
		t.Errorf("got %v", got)
	}
}

func TestRead(t *testing.T) {
	home(t, string(rune(0xFEFF))+"# mine\r\nFROM_FILE = \"a b=c\"\r\nBOTH=from-file\r\n")
	t.Setenv("BOTH", "from-env")
	v, err := Read([]string{"BOTH", "FROM_FILE"})
	if err != nil || v["BOTH"] != "from-env" || v["FROM_FILE"] != "a b=c" {
		t.Errorf("%v %q", err, map[string]string(v))
	}
	if v, err := Read([]string{"BOTH", "NOWHERE_1", "NOWHERE_2"}); err == nil || len(v) != 1 || !strings.Contains(err.Error(), "missing secret(s): NOWHERE_1, NOWHERE_2") {
		t.Errorf("got %v", err)
	}
	t.Setenv("SHORT", "abc")
	if _, err := Read([]string{"SHORT"}); err == nil || strings.Contains(err.Error(), "abc") {
		t.Errorf("got %v", err)
	}
	home(t, "")
	if v, err := Read(nil); err != nil || len(v) != 0 {
		t.Errorf("without secrets there is nothing to read: %v %v", v, err)
	}
}

func TestFillAndHide(t *testing.T) {
	v := Values{"TOKEN": `s3cr"t/+`, "LONG": `s3cr"t/+more`}
	if got := v.Fill("Bearer {{secret.TOKEN}} {{secret.OTHER}}"); got != `Bearer s3cr"t/+ {{secret.OTHER}}` {
		t.Errorf("got %q", got)
	}
	in := map[string]any{"a": []any{"{{secret.TOKEN}}", 1}}
	if out := v.FillJSON(in); fmt.Sprint(out) != `map[a:[s3cr"t/+ 1]]` || fmt.Sprint(in) != "map[a:[{{secret.TOKEN}} 1]]" {
		t.Errorf("got %v from %v", out, in)
	}
	for _, text := range []string{`Bearer s3cr"t/+`, `{"a":"s3cr\"t/+"}`, `/x?t=s3cr%22t%2F%2B`,
		"Basic " + base64.StdEncoding.EncodeToString([]byte(`s3cr"t/+`))} {
		if got := v.Hide(text); !strings.Contains(got, "(secret TOKEN)") || strings.Contains(got, "s3cr") {
			t.Errorf("%s: got %q", text, got)
		}
	}
	if got := v.Hide(`x s3cr"t/+more`); got != "x (secret LONG)" {
		t.Errorf("got %q", got)
	}
	if got := fmt.Sprintf("%v %+v %#v %s", v, v, v, v); strings.Contains(got, "s3cr") {
		t.Errorf("got %q", got)
	}
}

func TestWriterHidesValuesCutInTwo(t *testing.T) {
	var out strings.Builder
	v := Values{}
	w := &Writer{To: &out, Values: func() Values { return v }}
	fmt.Fprint(w, "no end of line")
	if out.String() != "no end of line" {
		t.Errorf("without secrets nothing waits: %q", out.String())
	}
	v["TOKEN"] = "s3cret"
	fmt.Fprint(w, "\na s3c")
	fmt.Fprint(w, "ret\nlast s3cret")
	w.Flush()
	if got, want := out.String(), "no end of line\na (secret TOKEN)\nlast (secret TOKEN)"; got != want {
		t.Errorf("got %q", got)
	}
}

func TestReadFromOnlyItsFile(t *testing.T) {
	t.Setenv("OF_THE_SERVER", "server-value")
	file := filepath.Join(t.TempDir(), "team.env")
	if err := os.WriteFile(file, []byte("OF_THE_TEAM=team-value\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if v, err := ReadFrom(file, []string{"OF_THE_TEAM"}); err != nil || v["OF_THE_TEAM"] != "team-value" {
		t.Error(err)
	}
	for _, f := range []string{file, ""} {
		if v, err := ReadFrom(f, []string{"OF_THE_SERVER"}); err == nil || len(v) != 0 {
			t.Errorf("%q: the environment of the server was read", f)
		}
	}
}
