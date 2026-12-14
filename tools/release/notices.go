package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// legal are the files whose text has to go with the program.
var legal = regexp.MustCompile(`(?i)^(licen[sc]e|copying|notice|patents)([.-][a-z]+)?$`)

// library is something of others that is in the binaries.
type library struct {
	name, source string
	dirs         map[string]bool // where its licences are
}

// notices are the licences of all that the binaries have inside: the Go modules of both programs, Go itself and the
// packages of the UI. A library without one is an error: it cannot be given to others before somebody looks at it.
func notices() ([]byte, error) {
	libs, err := goModules()
	if err != nil {
		return nil, err
	}
	more, err := uiPackages("ui")
	if err != nil {
		return nil, err
	}
	maps.Copy(libs, more)

	var out bytes.Buffer
	out.WriteString("Envyard includes the software below. Each one is under its own licence, and its source is at the address given.\n")
	for _, key := range slices.Sorted(maps.Keys(libs)) {
		l := libs[key]
		text, err := licences(l.dirs)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", l.name, err)
		}
		fmt.Fprintf(&out, "\n%s\n%s\n%s\n\n%s\n", strings.Repeat("=", 80), l.name, l.source, text)
	}
	return out.Bytes(), nil
}

func licences(dirs map[string]bool) (string, error) {
	var texts []string
	for _, dir := range slices.Sorted(maps.Keys(dirs)) {
		files, err := os.ReadDir(dir)
		if err != nil {
			return "", err
		}
		for _, f := range files {
			if f.IsDir() || !legal.MatchString(f.Name()) || strings.HasSuffix(f.Name(), ".go") {
				continue
			}
			b, err := os.ReadFile(filepath.Join(dir, f.Name()))
			if err != nil {
				return "", err
			}
			text := strings.TrimSpace(strings.ReplaceAll(string(b), "\r\n", "\n"))
			if !slices.Contains(texts, text) {
				texts = append(texts, text)
			}
		}
	}
	if len(texts) == 0 {
		return "", errors.New("it has no licence")
	}
	return strings.Join(texts, "\n\n"), nil
}

// goModules finds the modules of both programs, in every system. Some packages have a licence of their own.
func goModules() (map[string]library, error) {
	root, err := exec.Command("go", "env", "GOROOT").Output()
	if err != nil {
		return nil, err
	}
	libs := map[string]library{"go": {"The Go programming language", "https://go.dev", map[string]bool{strings.TrimSpace(string(root)): true}}}
	const format = `{{with .Module}}{{if not .Main}}{{.Path}}|{{.Version}}|{{.Dir}}|{{$.Dir}}{{end}}{{end}}`
	for _, t := range targets {
		for _, system := range t.systems {
			cmd := exec.Command("go", "list", "-deps", "-f", format, "./cmd/envyard", "./cmd/envyard-runtime")
			cmd.Env = append(os.Environ(), "GOOS="+system, "GOARCH="+t.arch, "CGO_ENABLED=0")
			cmd.Stderr = os.Stderr
			b, err := cmd.Output()
			if err != nil {
				return nil, fmt.Errorf("go list: %w", err)
			}
			for line := range strings.Lines(string(b)) {
				f := strings.Split(strings.TrimSpace(line), "|")
				if len(f) != 4 {
					continue
				}
				l, ok := libs[f[0]]
				if !ok {
					l = library{f[0] + " " + f[1], "https://pkg.go.dev/" + f[0] + "@" + f[1], map[string]bool{}}
					libs[f[0]] = l
				}
				for dir := f[3]; len(dir) >= len(f[2]); dir = filepath.Dir(dir) {
					l.dirs[dir] = true
				}
			}
		}
	}
	return libs, nil
}

// compilerOnly are dependencies of the Svelte compiler that come without a licence file. They are not in the app.
var compilerOnly = []string{"is-reference", "locate-character"}

// uiPackages reads those that npm installed for the UI, but the ones that only help to build it.
func uiPackages(dir string) (map[string]library, error) {
	b, err := os.ReadFile(filepath.Join(dir, "package-lock.json"))
	if err != nil {
		return nil, err
	}
	var lock struct {
		Packages map[string]struct {
			Version, License string
			Dev              bool
		}
	}
	if err := json.Unmarshal(b, &lock); err != nil {
		return nil, err
	}
	libs := map[string]library{}
	for path, p := range lock.Packages {
		_, name, ok := strings.Cut(path, "node_modules/")
		if !ok || p.Dev || strings.HasPrefix(name, "@types/") || slices.Contains(compilerOnly, name) {
			continue
		}
		at := filepath.Join(dir, filepath.FromSlash(path))
		if _, err := os.Stat(at); err != nil {
			return nil, fmt.Errorf("run `npm ci` in %s first: %w", dir, err)
		}
		libs["npm "+name] = library{name + " " + p.Version, "https://www.npmjs.com/package/" + name + "/v/" + p.Version, map[string]bool{at: true}}
	}
	return libs, nil
}
