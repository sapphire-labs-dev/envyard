package contract

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Source is a contract of a service. The files it imports come from where it is: the folder of the service or, one by
// one, contracts.fetch. Nothing that is not imported is read.
type Source struct {
	svc     *model.LoadedService
	ref     string // as in the manifest
	name    string // path in the service, or id
	fetched bool
}

// Of is the contract that a manifest names: a file of the service or contract:<id>.
func Of(s *model.LoadedService, ref string) Source {
	name, fetched := strings.CutPrefix(ref, model.ContractPrefix)
	if !fetched {
		name = path.Clean(filepath.ToSlash(ref))
	}
	return Source{svc: s, ref: ref, name: name, fetched: fetched}
}

func (src Source) String() string { return src.ref }

// maxFiles limits what a single contract may import.
const maxFiles = 200

// reader reads the files of a contract and remembers them.
type reader struct {
	Source
	files []readFile
}

type readFile struct {
	open  func() (string, error) // finds the file again, fetching it if this is another run
	stamp string
}

func (r *reader) read(open func() (string, error)) ([]byte, error) {
	if len(r.files) >= maxFiles {
		return nil, fmt.Errorf("it imports more than %d files", maxFiles)
	}
	file, err := open()
	if err != nil {
		return nil, err
	}
	b, err := os.ReadFile(file)
	r.files = append(r.files, readFile{open, stampOf(file)})
	return b, err
}

// main reads the contract itself.
func (r *reader) main() ([]byte, error) {
	return r.read(func() (string, error) { return r.svc.Contract(r.ref) })
}

// relative reads a file of the service, or a contract, by its path.
func (r *reader) relative(name string) ([]byte, error) {
	if name == r.name {
		return r.main()
	}
	if !filepath.IsLocal(filepath.FromSlash(name)) {
		return nil, fmt.Errorf("%s is outside of the service", name)
	}
	if r.fetched {
		return r.fetch(name)
	}
	return r.read(func() (string, error) { return r.svc.Resolve(name), nil })
}

func (r *reader) fetch(id string) ([]byte, error) {
	return r.read(func() (string, error) { return r.svc.Contract(model.ContractPrefix + id) })
}

// above lists the folders where the imports of a file of the service may be, from its own to the service's.
func (r *reader) above() []string {
	var out []string
	for d := path.Dir(r.name); ; d = path.Dir(d) {
		out = append(out, d)
		if d == "." || d == "/" || strings.HasPrefix(d, "..") {
			return out
		}
	}
}

// proto reads an import of a .proto file. Its path starts at a folder that the file does not name: one above it.
func (r *reader) proto(name string) ([]byte, error) {
	if !filepath.IsLocal(filepath.FromSlash(name)) {
		return nil, fmt.Errorf("invalid import %q", name)
	}
	if !r.fetched {
		for _, dir := range r.above() {
			if file := path.Join(dir, name); isFile(r.svc.Resolve(file)) {
				return r.relative(file)
			}
		}
	}
	if r.svc.Fetch == nil {
		return nil, fmt.Errorf("import %q is not in the service", name)
	}
	return r.fetch(name)
}

// avro reads the definition of a type that a schema uses by its full name.
func (r *reader) avro(name string) (map[string]any, error) {
	var b []byte
	var err error
	if file := r.avroFile(name); file != "" {
		b, err = r.relative(file)
	} else if r.svc.Fetch == nil {
		return nil, fmt.Errorf("type %s is not in the schema, and no .avsc file of the service defines it", name)
	} else {
		b, err = r.fetch(name)
	}
	if err != nil {
		return nil, err
	}
	def := avroTypes(b)[name]
	if def == nil {
		return nil, fmt.Errorf("contract:%s does not define the type %s", name, name)
	}
	return def, nil
}

func (r *reader) avroFile(name string) string {
	if r.fetched {
		return ""
	}
	for _, dir := range r.above() {
		found := ""
		_ = filepath.WalkDir(r.svc.Resolve(dir), func(file string, d fs.DirEntry, err error) error {
			switch {
			case err != nil:
				return nil // a folder that cannot be read has nothing for us
			case d.IsDir():
				if n := d.Name(); file != r.svc.Resolve(dir) && (strings.HasPrefix(n, ".") ||
					slices.Contains([]string{"target", "build", "bin", "out", "dist", "node_modules"}, n)) {
					return filepath.SkipDir
				}
			case filepath.Ext(file) == ".avsc":
				if b, err := os.ReadFile(file); err == nil && avroTypes(b)[name] != nil {
					if rel, err := filepath.Rel(r.svc.Dir, file); err == nil {
						found = filepath.ToSlash(rel)
						return filepath.SkipAll
					}
				}
			}
			return nil
		})
		if found != "" {
			return found
		}
	}
	return ""
}

// avroTypes are the types at the top of an .avsc file, by full name.
func avroTypes(b []byte) map[string]map[string]any {
	v, err := decodeJSON(b)
	if err != nil {
		return nil
	}
	list, ok := v.([]any)
	if !ok {
		list = []any{v}
	}
	out := map[string]map[string]any{}
	for _, t := range list {
		if m, ok := t.(map[string]any); ok {
			if name, ok := m["name"].(string); ok {
				space, _ := m["namespace"].(string)
				out[avroName(name, space)] = m
			}
		}
	}
	return out
}

func decodeJSON(b []byte) (any, error) {
	d := json.NewDecoder(strings.NewReader(string(b)))
	d.UseNumber()
	var v any
	err := d.Decode(&v)
	return v, err
}

func isFile(p string) bool { st, err := os.Stat(p); return err == nil && !st.IsDir() }

// stampOf identifies a version of a file: a git checkout replaces contracts at the same path.
func stampOf(file string) string {
	st, err := os.Stat(file)
	if err != nil {
		return file
	}
	return fmt.Sprintf("%s|%d|%d", file, st.ModTime().UnixNano(), st.Size())
}

type cached struct {
	value any
	files []readFile
}

func (c cached) fresh() bool {
	for _, f := range c.files {
		if file, err := f.open(); err != nil || stampOf(file) != f.stamp {
			return false
		}
	}
	return true
}

var (
	cacheMu sync.Mutex
	cache   = map[string]cached{}
)

// load parses a contract, or returns what it was if neither the contract nor its imports changed.
func load[T any](src Source, kind string, parse func(*reader) (T, error)) (T, error) {
	cacheMu.Lock()
	defer cacheMu.Unlock()
	key := strings.Join([]string{kind, src.svc.Dir, src.ref}, "|")
	if c, ok := cache[key]; ok && c.fresh() {
		return c.value.(T), nil
	}
	r := &reader{Source: src}
	v, err := parse(r)
	if err != nil {
		var none T
		return none, fmt.Errorf("cannot load %s %s of [%s]: %w", kind, src, src.svc.Name, err)
	}
	cache[key] = cached{v, r.files}
	return v, nil
}
