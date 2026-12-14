package engine

import (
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

// PlanFor slices the workspace for one flow.
func PlanFor(lw *model.LoadedWorkspace, fl *flowyard.Flow, opt plan.Options) (*plan.Plan, error) {
	return plan.Make(lw, plan.Source{
		Flow: fl.Name, Origin: fl.Origin(), Participants: fl.Participants(),
		Uses: fl.Uses(), Sent: map[string][]string{model.Kafka: fl.Sent(model.Kafka), model.SQS: fl.Sent(model.SQS)},
		MockedOn: fl.MockedOn(), MockedTo: fl.MockedTo(), Entrypoint: fl.Entrypoint(), Observed: fl.Observed(),
	}, opt)
}
