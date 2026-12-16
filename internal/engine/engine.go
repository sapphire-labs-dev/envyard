// Package engine runs Envyard's operations (deploy a flow, test, delete) for every front end: the CLI prints what
// happens, `envyard ui` streams it to the browser. Both see the same stages and results. An operation stops when its
// context ends.
package engine

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/sapphire-labs-dev/envyard/internal/execx"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/plan"
	"github.com/sapphire-labs-dev/envyard/internal/runner"
	"github.com/sapphire-labs-dev/envyard/internal/secret"
)

// ErrCancelled is how an operation ends when its context does.
var ErrCancelled = errors.New("cancelled")

// Engine runs operations, one at a time. Out receives the log (commands and their output); OnEvent, the live updates.
type Engine struct {
	Version string
	Out     io.Writer
	OnEvent func(Event)
	OnPlan  func(*model.LoadedWorkspace, *plan.Plan) // the CLI prints the plan before deploying
	What    string                                   // what runs, for who finds the cluster in use
	NoWait  bool                                     // fail if the cluster is in use, instead of waiting

	Shared  *Shared // nil: the cluster is only for this engine
	Secrets string  // with Shared: the file with the secrets of this workspace

	cluster func(name string) Cluster // tests have their own; nil: kind
	docker  Docker                    // the same; nil: the one of this machine

	secrets secret.Values  // those of the flow that runs
	hiding  *secret.Writer // Out without them

	runtime string          // image of the proxies and the agent, once built
	clock   clock           // of the run
	built   map[string]bool // local images built in this run: `test` deploys flow after flow and must not rebuild
}

// job is one flow on its way to the cluster, or there.
type job struct {
	*Engine
	lw *model.LoadedWorkspace
	p  *plan.Plan
	cl Cluster

	fresh   bool // the namespace is new: there is nothing from other runs
	changed bool // a scenario changed the variables of some service

	ids map[string]string // service -> the image behind its tag; "" when it is not known
}

func (e *Engine) job(lw *model.LoadedWorkspace, p *plan.Plan) *job {
	return &job{Engine: e, lw: lw, p: p, cl: e.clusterOf(lw)}
}

func (e *Engine) raw() io.Writer {
	if e.Out == nil {
		return os.Stdout
	}
	return e.Out
}

func (e *Engine) clusterOf(lw *model.LoadedWorkspace) Cluster {
	if e.cluster == nil {
		return execx.ClusterOf(lw.Workspace.Cluster, e.raw())
	}
	return e.cluster(lw.Workspace.Cluster.Name)
}

func (e *Engine) images() Docker {
	if e.docker == nil {
		return execx.Docker{Out: e.raw()}
	}
	return e.docker
}

func (e *Engine) out() io.Writer {
	if e.hiding == nil {
		e.hiding = &secret.Writer{To: e.raw(), Values: func() secret.Values { return e.secrets }}
	}
	return e.hiding
}

// say writes a line of the log, under the stage that runs.
func (e *Engine) say(format string, a ...any) { fmt.Fprintf(e.out(), "  "+format+"\n", a...) }

// hide keeps the secrets out of an error, which may have the log of a service.
func (e *Engine) hide(err error) error {
	if err == nil || e.secrets.Hide(err.Error()) == err.Error() {
		return err
	}
	return model.Errorf("%s", e.secrets.Hide(err.Error()))
}

func (e *Engine) emit(ev Event) {
	if e.OnEvent != nil {
		e.OnEvent(ev)
	}
}

// stage prints the CLI header and tells the UI that the stage started.
func (e *Engine) stage(flow, name string, n int) {
	e.clock.phase(name)
	fmt.Fprintf(e.out(), "\n==> %d/5 %s\n", n, name)
	e.emit(Event{Type: "stage", Flow: flow, Stage: name, Status: runner.Running})
}

// sayTime ends the run.
func (e *Engine) sayTime() {
	e.clock.phase("")
	if t := e.clock.String(); t != "" {
		fmt.Fprintf(e.out(), "\n%s\n", t)
	}
}

func (e *Engine) done(flow, name string, err error) {
	ev := Event{Type: "stage", Flow: flow, Stage: name, Status: runner.Passed}
	if errors.Is(err, ErrCancelled) {
		ev.Status = runner.Cancelled
	} else if err != nil {
		ev.Status, ev.Msg = runner.Failed, e.secrets.Hide(err.Error())
	}
	e.emit(ev)
}

// lock takes the cluster of a workspace: two runs at once would delete each other's services. The second one waits.
func (e *Engine) lock(ctx context.Context, lw *model.LoadedWorkspace) (func(), error) {
	if e.Shared != nil {
		return func() {}, nil
	}
	var waiting func(string)
	if !e.NoWait {
		waiting = func(why string) { fmt.Fprintf(e.out(), "waiting: %s\n", why) }
	}
	release, err := e.clusterOf(lw).Lock(ctx, cmp.Or(e.What, "envyard"), waiting)
	return release, ended(ctx, err)
}

// ended is the error of an operation: what failed because it was cancelled says nothing.
func ended(ctx context.Context, err error) error {
	if err != nil && ctx.Err() != nil {
		return ErrCancelled
	}
	return err
}

// Up deploys a flow and leaves it there. It returns the applied manifests file.
func (e *Engine) Up(ctx context.Context, lw *model.LoadedWorkspace, p *plan.Plan, opt DeployOptions) (string, error) {
	release, err := e.lock(ctx, lw)
	if err != nil {
		return "", err
	}
	defer release()
	if e.secrets, err = e.readSecrets(envSecrets(lw, p)); err != nil {
		return "", err
	}
	e.clock = clock{}
	defer e.sayTime()
	j := e.job(lw, p)
	file, err := j.deploy(ctx, opt)
	if err == nil {
		err = j.afterUp(ctx)
	}
	return file, e.hide(ended(ctx, err))
}

// Down deletes the cluster of a workspace, or only its namespace when others use the cluster; false: there was none.
func (e *Engine) Down(ctx context.Context, lw *model.LoadedWorkspace) (bool, error) {
	release, err := e.lock(ctx, lw)
	if err != nil {
		return false, err
	}
	defer release()
	cl := e.clusterOf(lw)
	if exists, err := cl.Exists(ctx); err != nil || !exists {
		return false, ended(ctx, err)
	}
	if e.Shared != nil {
		if flow, _ := cl.Active(ctx); flow == "" {
			return false, ended(ctx, nil)
		}
		return true, ended(ctx, cl.DeleteNamespace(ctx))
	}
	return true, ended(ctx, cl.Delete(ctx))
}
