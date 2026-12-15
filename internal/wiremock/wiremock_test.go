package wiremock

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

func TestLayouts(t *testing.T) {
	const ok = `{"request":{"method":"GET","url":"/x"},"response":{"status":200}}`
	for _, c := range []struct {
		name  string
		files map[string]string
		want  string // the files, or the error
	}{
		{"only mappings", map[string]string{"a.json": ok, "notes.txt": "x"}, "mappings/a.json"},
		{"standard", map[string]string{"mappings/v1/a.json": ok, "__files/b.txt": "hi"}, "__files/b.txt mappings/v1/a.json"},
		{"body file", map[string]string{"a.json": `{"response":{"bodyFileName":"b.txt"}}`, "__files/b.txt": "hi"}, "__files/b.txt mappings/a.json"},
		{"several in a file", map[string]string{"a.json": `{"mappings":[{"response":{"bodyFileName":"no.txt"}}]}`}, "answers with no.txt, which is not in __files/"},
		{"empty", map[string]string{"mappings/readme.md": "x"}, "no *.json mappings in"},
		{"broken", map[string]string{"a.json": "{"}, "mappings/a.json is not a WireMock mapping"},
	} {
		dir := t.TempDir()
		for name, text := range c.files {
			file := filepath.Join(dir, name)
			if err := errors.Join(os.MkdirAll(filepath.Dir(file), 0o755), os.WriteFile(file, []byte(text), 0o644)); err != nil {
				t.Fatal(err)
			}
		}
		files, err := Read(dir)
		got := strings.Join(model.SortedKeys(files), " ")
		if err != nil {
			got = err.Error()
		}
		if got != c.want && (err == nil || !strings.Contains(got, c.want)) {
			t.Errorf("%s: want %q, got %q", c.name, c.want, got)
		}
	}
}
