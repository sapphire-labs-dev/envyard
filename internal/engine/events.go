package engine

import (
	"fmt"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/plan"
	"github.com/sapphire-labs-dev/envyard/internal/runner"
)

// Stages of bringing a flow up, then running it. The UI draws them as a pipeline.
const (
	StageCluster   = "cluster"
	StageImages    = "images"
	StageNamespace = "namespace"
	StageApply     = "apply"
	StageRollout   = "rollout"
	StageRun       = "run"
)

// Stages in order; StageRun is only part of `test`.
var Stages = []string{StageCluster, StageImages, StageNamespace, StageApply, StageRollout, StageRun}

// Event is a live update: a stage of a flow started or ended, or a scenario/line changed status.
type Event struct {
	Type     string           `json:"type"` // "plan", "stage", "progress"
	Flow     string           `json:"flow"`
	Stage    string           `json:"stage,omitempty"`
	Status   runner.Status    `json:"status,omitempty"`
	Msg      string           `json:"msg,omitempty"`
	Plan     *PlanView        `json:"plan,omitempty"`
	Progress *runner.Progress `json:"progress,omitempty"`
}

// PlanView is a plan as the UI shows it.
type PlanView struct {
	Flow       string            `json:"flow"`
	Entrypoint string            `json:"entrypoint"`
	Services   map[string]string `json:"services"` // name -> mode
	Skipped    []string          `json:"skipped"`
	Infra      []string          `json:"infra"`
	Warnings   []string          `json:"warnings"`
}

// ViewOf summarizes a plan.
func ViewOf(p *plan.Plan) *PlanView {
	v := &PlanView{Flow: p.Flow, Entrypoint: p.Entrypoint, Services: map[string]string{}, Skipped: p.Skipped,
		Infra: model.SortedKeys(p.Infra), Warnings: p.Warnings}
	for _, s := range p.Services {
		v.Services[s.Name] = s.Mode.String()
	}
	return v
}

// PlanTogether slices the workspace for flows that share one environment. A service that runs for real in one of them does
// in all of them.
func PlanTogether(lw *model.LoadedWorkspace, flows []*flowyard.Flow, opt plan.Options) (*plan.Plan, error) {
	if len(flows) == 1 {
		return PlanFor(lw, flows[0], opt)
	}
	p, err := PlanFor(lw, flowyard.Together(flows), opt)
	if err != nil {
		return nil, err
	}
	mocked := map[string][]string{} // service that is real here -> flows that have it mocked when they run alone
	for _, fl := range flows {
		alone, err := PlanFor(lw, fl, opt)
		if err != nil {
			continue // an option for a service of another flow
		}
		for _, s := range alone.Services {
			if s.Mode.IsMock() && p.Real(s.Name) {
				mocked[s.Name] = append(mocked[s.Name], fl.Name)
			}
		}
	}
	for _, s := range model.SortedKeys(mocked) {
		p.Warnings = append(p.Warnings, fmt.Sprintf("%s is a mock in %s when run alone, but runs for real here: "+
			"what a Mock line does not answer, the service does", s, strings.Join(mocked[s], ", ")))
	}
	return p, nil
}

// PlanFor slices the workspace for one flow.
func PlanFor(lw *model.LoadedWorkspace, fl *flowyard.Flow, opt plan.Options) (*plan.Plan, error) {
	return plan.Make(lw, plan.Source{
		Flow: fl.Name, Origin: fl.Origin(), Participants: fl.Participants(),
		Uses: fl.Uses(), Sent: map[string][]string{model.Kafka: fl.Sent(model.Kafka), model.SQS: fl.Sent(model.SQS)},
		MockedOn: fl.MockedOn(), MockedTo: fl.MockedTo(), Entrypoint: fl.Entrypoint(), Observed: fl.Observed(),
	}, opt)
}
