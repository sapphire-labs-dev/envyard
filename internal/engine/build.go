package engine

import (
	"bytes"
	"context"
	"io"
	"path/filepath"
	"sync"

	"github.com/sapphire-labs-dev/envyard/internal/buildcache"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/plan"
)

// atOnce is how many images are built at the same time: a build uses more than one processor, and memory.
const atOnce = 4

// build builds the local images of the plan, but those that this run built already or whose code did not change.
func (j *job) build(ctx context.Context, all bool) error {
	dir, err := model.WorkDir(j.lw.Root())
	if err != nil {
		return err
	}
	cache := buildcache.Open(filepath.Join(dir, "builds.json"))
	sources := map[string]string{}
	var todo []plan.Service
	for _, s := range j.p.Local() {
		if j.built[s.Image] {
			continue
		}
		source := buildcache.Source(j.lw.MustService(s.Name)) // before the build: the code may change meanwhile
		if !all && cache.Same(s.Image, source, j.images().ImageID(ctx, s.Image)) {
			j.say("%s did not change since its last build (--rebuild builds it anyway)", s.Name)
			j.builtNow(s.Image)
			continue
		}
		sources[s.Image] = source
		todo = append(todo, s)
	}
	if err := j.buildAll(ctx, todo); err != nil {
		return err
	}
	for _, s := range todo {
		j.builtNow(s.Image)
		if err := cache.Built(s.Image, sources[s.Image], j.images().ImageID(ctx, s.Image)); err != nil {
			j.say("warning: %s will be built again the next time: %v", s.Name, err)
		}
	}
	return nil
}

func (e *Engine) builtNow(image string) {
	if e.built == nil {
		e.built = map[string]bool{}
	}
	e.built[image] = true
}

// buildAll builds some images, a few at the same time. The first that fails stops the others.
func (j *job) buildAll(ctx context.Context, services []plan.Service) error {
	if len(services) == 1 { // alone, it has the terminal: its progress is shown
		return j.images().Build(ctx, j.raw(), j.lw.MustService(services[0].Name), services[0].Image)
	}
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	var (
		wg     sync.WaitGroup
		lines  sync.Mutex
		places = make(chan struct{}, atOnce)
		out    = j.raw()
	)
	for _, s := range services {
		wg.Go(func() {
			places <- struct{}{}
			defer func() { <-places }()
			if ctx.Err() != nil {
				return
			}
			w := &prefixed{mu: &lines, out: out, prefix: "  [" + s.Name + "] "}
			err := j.images().Build(ctx, w, j.lw.MustService(s.Name), s.Image)
			w.flush()
			if err != nil {
				stop(model.Errorf("%s: %v", s.Name, err)) // only the first one counts
			}
		})
	}
	wg.Wait()
	return context.Cause(ctx)
}

// prefixed writes whole lines that say whose they are.
type prefixed struct {
	mu     *sync.Mutex // of out
	out    io.Writer
	prefix string
	rest   []byte
}

func (p *prefixed) Write(b []byte) (int, error) {
	p.rest = append(p.rest, b...)
	for {
		line, rest, ok := bytes.Cut(p.rest, []byte("\n"))
		if !ok {
			return len(b), nil
		}
		p.rest = rest
		p.line(line)
	}
}

func (p *prefixed) flush() {
	p.line(p.rest)
	p.rest = nil
}

func (p *prefixed) line(text []byte) {
	if text = bytes.TrimSpace(text); len(text) == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	_, _ = io.WriteString(p.out, p.prefix+string(text)+"\n")
}
