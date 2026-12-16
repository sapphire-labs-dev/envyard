package scaffold

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Entry is a service in the catalog of a workspace.
type Entry struct{ Path, Repo, Ref, Dir, Version string }

func (e Entry) text() string {
	var parts []string
	for _, f := range []struct{ key, value string }{{"path", e.Path}, {"repo", e.Repo}, {"ref", e.Ref}, {"dir", e.Dir}, {"version", e.Version}} {
		if f.value != "" {
			parts = append(parts, f.key+": "+text(f.value))
		}
	}
	return "{ " + strings.Join(parts, ", ") + " }"
}

// Workspace is the first text of a workspace.
func Workspace(name string) string {
	return `apiVersion: envyard.io/v1alpha1
kind: Workspace
name: ` + text(name) + `

# One line for each service: 'envyard add service <folder>' writes it, and the envyard.yaml of the service.
services: {}
`
}

var (
	notInName    = regexp.MustCompile(`[^a-z0-9]+`)
	servicesLine = regexp.MustCompile(`^services\s*:\s*(\{\s*\}|~|null)?\s*(#.*)?$`)
)

// Name makes the name of a service from any text.
func Name(text string) string {
	n := strings.Trim(notInName.ReplaceAllString(strings.ToLower(text), "-"), "-")
	if n != "" && (n[0] < 'a' || n[0] > 'z') {
		n = "svc-" + n
	}
	return strings.Trim(n[:min(len(n), 50)], "-")
}

// AddToCatalog puts a service in the text of a workspace, and leaves the rest as it is, comments included.
func AddToCatalog(workspace, name string, e Entry) (string, error) {
	type catalog struct {
		Services map[string]any `yaml:"services"`
	}
	var was catalog
	if err := yaml.Unmarshal([]byte(workspace), &was); err != nil {
		return "", model.Errorf("cannot parse the workspace: %v", err)
	}
	if _, ok := was.Services[name]; ok {
		return "", model.Errorf("'%s' is already in the workspace", name)
	}
	byHand := model.Errorf("cannot change 'services' of the workspace as it is written; add this line to it:\n  %s: %s", name, e.text())
	nl := "\n"
	if strings.Contains(workspace, "\r\n") {
		nl = "\r\n"
	}
	lines := strings.Split(strings.TrimRight(strings.ReplaceAll(workspace, "\r\n", "\n"), "\n"), "\n")
	at, indent := slices.IndexFunc(lines, servicesLine.MatchString), "  "
	if at < 0 {
		if was.Services != nil {
			return "", byHand
		}
		lines = append(lines, "", "services:")
		at = len(lines) - 1
	}
	if strings.Contains(lines[at], "{") || len(was.Services) == 0 {
		lines[at] = "services:"
	}
	end := at + 1 // after the last line of the block
	for i := at + 1; i < len(lines); i++ {
		l := lines[i]
		code := strings.TrimLeft(l, " ")
		if code == "" || code[0] == '#' {
			continue
		}
		if code == l {
			break
		}
		if end == at+1 {
			indent = l[:len(l)-len(code)]
		}
		end = i + 1
	}
	lines = slices.Insert(lines, end, indent+name+": "+e.text())
	out := strings.Join(lines, nl) + nl
	var is catalog
	if err := yaml.Unmarshal([]byte(out), &is); err != nil || is.Services[name] == nil || len(is.Services) != len(was.Services)+1 {
		return "", byHand
	}
	return out, nil
}

// WriteNew writes a file that must not be there yet.
func WriteNew(file, text string) error {
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(file, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if os.IsExist(err) {
		return model.Errorf("%s is already there", file)
	}
	if err != nil {
		return err
	}
	_, err = f.WriteString(text)
	if end := f.Close(); err == nil {
		err = end
	}
	return err
}
