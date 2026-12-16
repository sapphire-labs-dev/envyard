package engine

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/sapphire-labs-dev/envyard/internal/runner"
)

// seededFile has the tables that had rows before any scenario ran: what the migrations put there, which must stay.
const seededFile = "seeded.json"

func (j *job) forgetSeeded() error {
	dir, err := j.work()
	if err != nil {
		return err
	}
	if err := os.Remove(filepath.Join(dir, seededFile)); !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// seeded writes down which tables of a new environment have rows, by database.
func (j *job) seeded(agent *runner.AgentClient, databases []string) (map[string][]string, error) {
	if len(databases) == 0 {
		return nil, nil
	}
	dir, err := j.work()
	if err != nil {
		return nil, err
	}
	tables, err := agent.Seeded(databases)
	if err != nil {
		return nil, err
	}
	b, err := json.Marshal(tables)
	if err != nil {
		return nil, err
	}
	return tables, os.WriteFile(filepath.Join(dir, seededFile), b, 0o644)
}

// afterUp does it for the runs that come later.
func (j *job) afterUp(ctx context.Context) error {
	clean, err := j.resetFor()
	if !j.fresh || err != nil || len(clean.Databases) == 0 {
		return err
	}
	agent, stop, err := j.agent(ctx)
	if err != nil {
		return err
	}
	defer stop()
	_, err = j.seeded(agent, clean.Databases)
	return err
}

// clean takes away, once, what other runs left in an environment that is reused.
func (j *job) clean(agent *runner.AgentClient, r *runner.Runner, keepData bool) (err error) {
	r.ResetFlow = r.Reset
	if j.fresh {
		r.ResetFlow.Keep, err = j.seeded(agent, r.Reset.Databases)
		return err
	}
	dir, err := j.work()
	if err != nil {
		return err
	}
	keep := map[string][]string{}
	if b, err := os.ReadFile(filepath.Join(dir, seededFile)); err == nil {
		if err := json.Unmarshal(b, &keep); err != nil {
			return err
		}
	} else if len(r.Reset.Databases) > 0 && !keepData {
		j.say("the databases keep their data: it is not known which rows came with the deploy. Use --reset to empty them")
	}
	r.ResetFlow.Keep = keep
	if keepData || r.ResetAll {
		return nil
	}
	j.say("cleaning what other runs left (--keep-data keeps it)")
	_, err = agent.Reset(r.ResetFlow)
	return err
}
