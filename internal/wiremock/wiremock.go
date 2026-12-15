// Package wiremock reads the folders with the stubs of WireMock: the standard layout, with mappings/ and __files/, or
// only the mappings.
package wiremock

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Names of the folders that WireMock reads.
const (
	Mappings = "mappings"
	Files    = "__files"
)

// maxSize is what fits in a ConfigMap, with what Kubernetes adds to it.
const maxSize = 900 << 10

// Read returns the files of a folder by their path in WireMock: "mappings/a.json", "__files/b.txt"... It fails on what
// WireMock would refuse when it starts.
func Read(dir string) (map[string][]byte, error) {
	from, standard := dir, false
	if st, err := os.Stat(filepath.Join(dir, Mappings)); err == nil && st.IsDir() {
		from, standard = filepath.Join(dir, Mappings), true
	}
	out := map[string][]byte{}
	if err := add(out, from, Mappings, standard); err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, model.Errorf("no *.json mappings in %s", from)
	}
	if err := add(out, filepath.Join(dir, Files), Files, true); err != nil {
		return nil, err
	}
	size := 0
	for _, name := range model.SortedKeys(out) {
		size += len(out[name])
		if !strings.HasPrefix(name, Mappings+"/") {
			continue
		}
		if err := checkMapping(out, name); err != nil {
			return nil, err
		}
	}
	if size > maxSize {
		return nil, model.Errorf("the stubs in %s have %d KB; the limit is %d KB", dir, size>>10, maxSize>>10)
	}
	return out, nil
}

func checkMapping(all map[string][]byte, name string) error {
	type stub struct {
		Response struct {
			BodyFileName string `json:"bodyFileName"`
		} `json:"response"`
	}
	var file struct {
		stub
		Mappings []stub `json:"mappings"`
	}
	if err := json.Unmarshal(all[name], &file); err != nil {
		return model.Errorf("%s is not a WireMock mapping: %v", name, err)
	}
	for _, s := range append(file.Mappings, file.stub) {
		body := s.Response.BodyFileName
		if body == "" || strings.Contains(body, "{{") { // a template is only known with the request
			continue
		}
		if _, ok := all[path.Join(Files, body)]; !ok {
			return model.Errorf("%s answers with %s, which is not in %s/", name, body, Files)
		}
	}
	return nil
}

// add reads the files of a folder that may not be there.
func add(out map[string][]byte, dir, as string, deep bool) error {
	err := filepath.WalkDir(dir, func(file string, d fs.DirEntry, err error) error {
		switch {
		case err != nil:
			return err
		case d.IsDir() && file != dir && !deep:
			return filepath.SkipDir
		case d.IsDir(), as == Mappings && !strings.HasSuffix(d.Name(), ".json"):
			return nil
		}
		b, err := os.ReadFile(file)
		if err != nil {
			return err
		}
		name, err := filepath.Rel(dir, file)
		out[as+"/"+filepath.ToSlash(name)] = b
		return err
	})
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("cannot read %s: %w", dir, err)
	}
	return nil
}
