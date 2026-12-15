package history

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/sapphire-labs-dev/envyard/internal/coverage"
	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Keep is how many runs stay; saving one more deletes the oldest.
const Keep = 300

// Store has the runs of a workspace, in .envyard/runs: <id>.json is all of a run, <id>.sum what the lists need of it and
// <id>.html its report. Other programs write there too.
type Store struct {
	root string // of the workspace
	mu   sync.Mutex
	live map[string]*Run // those of this program that have not been saved
	seen map[string]Record
}

// Open reads the history of the workspace in a folder.
func Open(root string) *Store {
	return &Store{root: root, live: map[string]*Run{}, seen: map[string]Record{}}
}

func (s *Store) dir() string { return filepath.Join(s.root, ".envyard", "runs") }

func (s *Store) file(id, ext string) string { return filepath.Join(s.dir(), id+ext) }

// JUnitFile is the JUnit report of a run.
func (s *Store) JUnitFile(id string) string { return s.file(id, ".xml") }

// ReportFile is the HTML report of a run.
func (s *Store) ReportFile(id string) string { return s.file(id, ".html") }

// Add shows a run that has just started.
func (s *Store) Add(r *Run) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.live[r.ID] = r
}

// refresh finds what is new in the folder. The caller has the lock.
func (s *Store) refresh() {
	files, _ := filepath.Glob(filepath.Join(s.dir(), "*.json"))
	there := map[string]bool{}
	for _, f := range files {
		id := strings.TrimSuffix(filepath.Base(f), ".json")
		there[id] = true
		if _, ok := s.seen[id]; ok {
			continue
		}
		var rec Record
		if b, err := os.ReadFile(s.file(id, ".sum")); err != nil || json.Unmarshal(b, &rec) != nil {
			run, err := s.read(id) // of an Envyard that did not write it
			if err != nil {
				continue // it may be half written: the next time
			}
			rec = run.Record
		}
		if rec.ID == id { // what is in a file must not say which other file to open
			s.seen[id] = rec
		}
	}
	for id := range s.seen {
		if !there[id] {
			delete(s.seen, id)
		}
	}
}

func (s *Store) read(id string) (*Run, error) {
	b, err := os.ReadFile(s.file(id, ".json"))
	if err != nil {
		return nil, err
	}
	r := &Run{}
	if err := json.Unmarshal(b, r); err != nil {
		return nil, err
	}
	if r.ID != id {
		return nil, fmt.Errorf("%s is not a run", id)
	}
	if r.going() { // the program ended during the run
		r.Status, r.Error = Failed, "interrupted"
	}
	if r.Cases == nil && r.Report != nil {
		for _, f := range r.Report.Flows {
			for _, c := range f.Cases {
				r.Cases = append(r.Cases, Case{Key: c.File + "::" + c.Name, Flow: f.Name, Line: c.Line, OK: c.OK, MS: c.MS, Failures: c.Failures})
			}
		}
	}
	return r, nil
}

// Get returns a run, or nil. Only the runs that are there become file names.
func (s *Store) Get(id string) *Run {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r := s.live[id]; r != nil {
		return r
	}
	s.refresh()
	if _, ok := s.seen[id]; !ok {
		return nil
	}
	r, err := s.read(id)
	if err != nil {
		return nil
	}
	return r
}

// Records are the runs, newest first.
func (s *Store) Records() []Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refresh()
	out := make([]Record, 0, len(s.seen)+len(s.live))
	for id, r := range s.seen {
		if s.live[id] == nil {
			out = append(out, r)
		}
	}
	for _, r := range s.live {
		r.mu.Lock()
		out = append(out, r.Record)
		r.mu.Unlock()
	}
	slices.SortFunc(out, func(a, b Record) int { return strings.Compare(b.ID, a.ID) })
	return out
}

// List are the runs without their scenarios, newest first.
func (s *Store) List() []Summary {
	out := []Summary{}
	for _, r := range s.Records() {
		out = append(out, r.Summary)
	}
	return out
}

// Save writes a run that ended.
func (s *Store) Save(r *Run) error {
	if _, err := model.WorkDir(s.root, "runs"); err != nil {
		return err
	}
	all := r.Snapshot()
	for _, f := range []struct {
		ext  string
		what any
	}{{".sum", all.Record}, {".json", all}} { // the one that says that it is there goes last
		b, err := json.Marshal(f.what)
		if err != nil {
			return err
		}
		tmp := s.file(r.ID, f.ext+".tmp")
		if err := os.WriteFile(tmp, b, 0o644); err != nil {
			return err
		}
		if err := os.Rename(tmp, s.file(r.ID, f.ext)); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.live, r.ID)
	s.refresh()
	ids := model.SortedKeys(s.seen)
	for _, id := range ids[:max(0, len(ids)-Keep)] {
		if err := s.remove(id); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) remove(id string) error {
	delete(s.seen, id)
	for _, ext := range []string{".html", ".xml", ".sum", ".json"} {
		if err := os.Remove(s.file(id, ext)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	return nil
}

// Delete forgets a run that ended.
func (s *Store) Delete(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.live[id] != nil {
		return fmt.Errorf("run %s is still going", id)
	}
	s.refresh()
	if _, ok := s.seen[id]; !ok {
		return fmt.Errorf("run %s not found", id)
	}
	return s.remove(id)
}

// LastFailed selects the scenarios that failed the last time that each one ran, and says how many they are. Those that are
// not in the catalog any more do not count.
func (s *Store) LastFailed(cat *flowyard.Catalog) (flowyard.Selection, int) {
	last := map[string]bool{}
	for _, r := range s.Records() {
		if r.Status == Cancelled || r.Status == Running || r.Status == Queued {
			continue
		}
		for _, c := range r.Cases {
			if _, newer := last[c.Key]; !newer {
				last[c.Key] = c.OK
			}
		}
	}
	failed := func(f *flowyard.File, sc *flowyard.Scenario) bool {
		ok, ran := last[Key(s.root, f.Path, sc.Name)]
		return ran && !ok
	}
	n := 0
	for _, name := range cat.Names() {
		for _, f := range cat.Flows[name].Files {
			for i := range f.Scenarios {
				if failed(f, &f.Scenarios[i]) {
					n++
				}
			}
		}
	}
	return failed, n
}

// Choose finds what a request runs: its scenarios (nil: all) and, of the flows, those that have any of them.
func (s *Store) Choose(cat *flowyard.Catalog, flows []string, req Request) (flowyard.Selection, []string, error) {
	var only flowyard.Selection
	if len(req.Scenarios) > 0 {
		var err error
		if only, err = cat.Select(req.Scenarios); err != nil {
			return nil, nil, err
		}
	}
	if req.Failed {
		failed, _ := s.LastFailed(cat)
		chosen := only
		only = func(f *flowyard.File, sc *flowyard.Scenario) bool {
			return failed(f, sc) && (chosen == nil || chosen(f, sc))
		}
	}
	if only == nil {
		return nil, flows, nil
	}
	var out []string
	for _, name := range flows {
		if fl := cat.Flows[name]; fl == nil || fl.Only(only).Scenarios() > 0 { // who runs them says that it is not there
			out = append(out, name)
		}
	}
	if len(out) == 0 && !req.Failed {
		return nil, nil, model.Errorf("the flow has no such scenario")
	}
	return only, out, nil
}

// Observed is what the services did in the last runs.
func (s *Store) Observed() (out []coverage.Point) {
	n := 0
	for _, r := range s.Records() {
		if len(r.Cases) == 0 {
			continue
		}
		if n++; n > window {
			break
		}
		out = append(out, r.Observed...)
	}
	return out
}
