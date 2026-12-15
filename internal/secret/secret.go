// Package secret reads the {{secret.NAME}} of manifests and scenarios from this machine, and hides their values.
package secret

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

var ref = regexp.MustCompile(`\{\{\s*secret\.([A-Za-z_][A-Za-z0-9_]*)\s*\}\}`)

// Names are the secrets that the texts use, without repetition.
func Names(texts ...string) []string {
	var out []string
	for _, t := range texts {
		for _, m := range ref.FindAllStringSubmatch(t, -1) {
			out = append(out, m[1])
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// Values are the secrets read: name -> value. They must not be written anywhere.
type Values map[string]string

// String keeps the values out of logs, whatever prints them.
func (Values) String() string { return "(hidden)" }

// GoString is String for %#v.
func (Values) GoString() string { return "(hidden)" }

// shortest is the length of a value that can be hidden: a shorter one is also part of other words.
const shortest = 4

// File is where the secrets are when they are not environment variables: NAME=value per line. It is out of every
// repository.
func File() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".envyard", "secrets.env"), nil
}

// Read gets the values of some secrets from the environment variables or the file. The error names those missing, and
// comes with the others.
func Read(names []string) (Values, error) {
	if len(names) == 0 {
		return Values{}, nil
	}
	path, err := File()
	if err != nil {
		return nil, err
	}
	return read(names, path, os.Getenv, "Set them as environment variables, or as NAME=value lines in "+path)
}

// ReadFrom gets them from a file, and from nowhere else.
func ReadFrom(path string, names []string) (Values, error) {
	nowhere := func(string) string { return "" }
	if path == "" {
		return read(names, os.DevNull, nowhere, "This server has no secrets for this team")
	}
	return read(names, path, nowhere, "They go in the file of secrets that the server has for this team")
}

func read(names []string, path string, env func(string) string, where string) (Values, error) {
	b, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	file := parse(string(b))
	out := Values{}
	var missing []string
	for _, n := range names {
		v := env(n)
		if v == "" {
			v = file[n]
		}
		switch {
		case v == "":
			missing = append(missing, n)
			continue
		case len(v) < shortest:
			return nil, model.Errorf("the secret %s has less than %d characters: Envyard could not hide it", n, shortest)
		}
		out[n] = v
	}
	if len(missing) > 0 {
		return out, model.Errorf("missing secret(s): %s. %s", strings.Join(missing, ", "), where)
	}
	return out, nil
}

func parse(text string) map[string]string {
	out := map[string]string{}
	for line := range strings.Lines(strings.TrimPrefix(text, string(rune(0xFEFF)))) {
		line = strings.TrimSpace(line)
		name, value, ok := strings.Cut(line, "=")
		if !ok || strings.HasPrefix(line, "#") {
			continue
		}
		value = strings.TrimSpace(value)
		if n := len(value); n >= 2 && (value[0] == '"' || value[0] == '\'') && value[n-1] == value[0] {
			value = value[1 : n-1]
		}
		out[strings.TrimSpace(name)] = value
	}
	return out
}

// Fill puts the values in a text.
func (v Values) Fill(text string) string {
	return ref.ReplaceAllStringFunc(text, func(s string) string {
		if value, ok := v[ref.FindStringSubmatch(s)[1]]; ok {
			return value
		}
		return s
	})
}

// FillJSON puts the values in the strings of decoded JSON, which stays as it was: the result is a copy.
func (v Values) FillJSON(x any) any {
	switch t := x.(type) {
	case string:
		return v.Fill(t)
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = v.FillJSON(e)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, e := range t {
			out[k] = v.FillJSON(e)
		}
		return out
	}
	return x
}

// Hide replaces the values in a text with their names, also when they are part of JSON, a URL or Basic authentication.
func (v Values) Hide(text string) string {
	if len(v) == 0 || text == "" {
		return text
	}
	type pair struct{ value, name string }
	var all []pair
	for name, value := range v {
		inJSON, _ := json.Marshal(value)
		for _, form := range []string{value, strings.Trim(string(inJSON), `"`), url.QueryEscape(value), url.PathEscape(value),
			base64.StdEncoding.EncodeToString([]byte(value)), base64.URLEncoding.EncodeToString([]byte(value))} {
			all = append(all, pair{form, name})
		}
		if lines := strings.Split(value, "\n"); len(lines) > 1 { // a key, for example: it may be shown line by line
			for _, l := range lines {
				if l = strings.TrimSpace(l); len(l) >= 16 {
					all = append(all, pair{l, name})
				}
			}
		}
	}
	slices.SortFunc(all, func(a, b pair) int { // a value may contain another
		if d := len(b.value) - len(a.value); d != 0 {
			return d
		}
		return strings.Compare(a.name+a.value, b.name+b.value)
	})
	for _, p := range all {
		text = strings.ReplaceAll(text, p.value, "(secret "+p.name+")")
	}
	return text
}

// Writer hides the values from what is written through it. It writes whole lines, so a value is never cut in two;
// Flush writes what is left.
type Writer struct {
	To     io.Writer
	Values func() Values

	rest []byte
}

// Write implements io.Writer.
func (w *Writer) Write(p []byte) (int, error) {
	v := w.Values()
	if len(v) == 0 && len(w.rest) == 0 {
		return w.To.Write(p)
	}
	w.rest = append(w.rest, p...)
	end := bytes.LastIndexByte(w.rest, '\n') + 1
	if end == 0 {
		return len(p), nil
	}
	_, err := io.WriteString(w.To, v.Hide(string(w.rest[:end])))
	w.rest = append([]byte(nil), w.rest[end:]...)
	return len(p), err
}

// Flush writes the last line when it has no end.
func (w *Writer) Flush() {
	if len(w.rest) > 0 {
		_, _ = io.WriteString(w.To, w.Values().Hide(string(w.rest)))
		w.rest = nil
	}
}
