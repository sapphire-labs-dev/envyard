// Package buildcache tells whether the image of a service would come out the same if it were built again. A test that runs
// old code is worse than a slow one: in doubt, it would not.
package buildcache

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// outputs are the folders that Maven and others write; no source is there.
var outputs = []string{"target", ".git", ".idea", "node_modules"}

// Source identifies what the image of a service is built from, or is "" when that cannot be told. Only Maven can be: Docker
// has its own cache, and nobody knows what a command reads.
func Source(s *model.LoadedService) string {
	if b := s.Manifest.Image.Build; b == nil || b.Type != "jib" {
		return ""
	}
	h := sha256.New()
	fmt.Fprintln(h, "jib 1", os.Getenv("JAVA_HOME"), os.Getenv("MAVEN_OPTS"), os.Getenv("MAVEN_ARGS"))
	poms, ok := pomsOf(s.Dir)
	if !ok {
		return ""
	}
	for _, p := range poms {
		fmt.Fprintf(h, "pom %d\n", len(p))
		_, _ = h.Write(p)
	}
	err := filepath.WalkDir(s.Dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != s.Dir && slices.Contains(outputs, d.Name()) && filepath.Dir(path) == filepath.Clean(s.Dir) {
				return filepath.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() { // a link may lead anywhere
			return fmt.Errorf("%s is not a file", path)
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		info, err := f.Stat()
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(s.Dir, path)
		fmt.Fprintf(h, "%q %d\n", filepath.ToSlash(rel), info.Size())
		_, err = io.Copy(h, f)
		return err
	})
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

type pom struct {
	Version string `xml:"version"`
	Parent  *struct {
		Version      string  `xml:"version"`
		RelativePath *string `xml:"relativePath"`
	} `xml:"parent"`
}

// moving is a version that may be another thing tomorrow: LATEST, RELEASE, a range, or that of another module of the same
// project, which Maven takes from its local repository.
var moving = regexp.MustCompile(`>\s*(LATEST|RELEASE|[\[(][^<]*)\s*</(version|[\w.-]*[vV]ersion)>|\$\{(project\.|pom\.)?(parent\.)?(version|revision)\}`)

// pomsOf reads the parents of the pom.xml of a folder that are in this machine. It is false when the build uses what is not
// there: snapshots, whose content changes without changing their version.
func pomsOf(dir string) ([][]byte, bool) {
	var out [][]byte
	file := filepath.Join(dir, "pom.xml")
	for range 10 {
		b, err := os.ReadFile(file)
		if err != nil {
			return nil, false
		}
		var p pom
		if xml.Unmarshal(b, &p) != nil {
			return nil, false
		}
		own := 0 // the versions of the project and its parent say nothing about its dependencies
		if strings.Contains(p.Version, "SNAPSHOT") {
			own++
		}
		if p.Parent != nil && strings.Contains(p.Parent.Version, "SNAPSHOT") {
			own++
		}
		if bytes.Count(b, []byte("SNAPSHOT")) > own || moving.Match(b) || (len(out) == 0 && bytes.Contains(b, []byte("<modules>"))) {
			return nil, false
		}
		out = append(out, b)
		if p.Parent == nil {
			return out, true
		}
		up := "../pom.xml"
		if p.Parent.RelativePath != nil {
			up = strings.TrimSpace(*p.Parent.RelativePath)
		}
		next := filepath.Join(filepath.Dir(file), filepath.FromSlash(up))
		if st, err := os.Stat(next); err == nil && st.IsDir() {
			next = filepath.Join(next, "pom.xml")
		}
		if _, err := os.Stat(next); up == "" || err != nil {
			// it comes from a repository, where only a snapshot changes
			return out, !strings.Contains(p.Parent.Version, "SNAPSHOT")
		}
		file = next
	}
	return nil, false
}

// Cache remembers what each image was built from, in a file.
type Cache struct {
	file   string
	builds map[string]build
}

type build struct {
	Source string `json:"source"`
	ID     string `json:"id"` // of the image: another workspace may have built one with the same name
}

// Open reads the file. Without it, or if it cannot be read, everything is built.
func Open(file string) *Cache {
	c := &Cache{file: file, builds: map[string]build{}}
	if b, err := os.ReadFile(file); err == nil {
		_ = json.Unmarshal(b, &c.builds)
	}
	if c.builds == nil {
		c.builds = map[string]build{}
	}
	return c
}

// Same tells whether an image, which now has this id, was built from this source.
func (c *Cache) Same(image, source, id string) bool {
	return source != "" && id != "" && c.builds[image] == build{source, id}
}

// Built remembers a build.
func (c *Cache) Built(image, source, id string) error {
	if source == "" || id == "" {
		delete(c.builds, image)
	} else {
		c.builds[image] = build{source, id}
	}
	b, err := json.MarshalIndent(c.builds, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(c.file, b, 0o644)
}
