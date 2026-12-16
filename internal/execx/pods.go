package execx

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Pod is how a pod of the flow is doing.
type Pod struct {
	Service  string    `json:"service"`
	Name     string    `json:"name"`
	Image    string    `json:"image"`
	Ready    bool      `json:"ready"`
	State    string    `json:"state"`    // "Running", or why it does not: "CrashLoopBackOff"
	Restarts int       `json:"restarts"` // of all its containers
	LastEnd  string    `json:"lastEnd"`  // why a container ended the last time: "OOMKilled (exit code 137)"
	Started  time.Time `json:"started"`
	Warnings []string  `json:"warnings"` // the last events that are not normal
}

// Pods are those of the flow, by service.
func (c Cluster) Pods(ctx context.Context) ([]Pod, error) {
	out, ok := c.kubectl(ctx, "get", "pods", "-o", "json")
	var list struct{ Items []podItem }
	if err := json.Unmarshal([]byte(out), &list); !ok || err != nil {
		return nil, model.Errorf("cannot see the pods of the cluster %s: %s", c.Name, cut(out, 300))
	}
	warnings := c.warnings(ctx)
	pods := []Pod{}
	for _, i := range list.Items {
		p := i.state()
		p.Warnings = warnings[p.Name]
		if p.Warnings == nil {
			p.Warnings = []string{}
		}
		pods = append(pods, p)
	}
	slices.SortFunc(pods, func(a, b Pod) int { return strings.Compare(a.Service+" "+a.Name, b.Service+" "+b.Name) })
	return pods, nil
}

type podItem struct {
	Metadata struct {
		Name              string
		Labels            map[string]string
		DeletionTimestamp *time.Time
	}
	Status struct {
		Phase             string
		StartTime         time.Time
		ContainerStatuses []struct {
			Image        string
			Ready        bool
			RestartCount int
			State        containerState
			LastState    containerState
		}
	}
}

func (i podItem) state() Pod {
	p := Pod{Name: i.Metadata.Name, Service: i.Metadata.Labels[k8s.LabelApp], State: i.Status.Phase, Started: i.Status.StartTime, Ready: true}
	if p.Service == "" {
		p.Service = p.Name
	}
	for n, s := range i.Status.ContainerStatuses {
		if n == 0 {
			p.Image = s.Image
		}
		p.Ready = p.Ready && s.Ready
		p.Restarts += s.RestartCount
		if w := s.State.Waiting; w != nil && w.Reason != "" {
			p.State = w.Reason
		}
		if t := s.State.Terminated; t != nil {
			p.State = t.Reason
		}
		if t := s.LastState.Terminated; t != nil {
			p.LastEnd = fmt.Sprintf("%s (exit code %d)", t.Reason, t.ExitCode)
		}
	}
	if len(i.Status.ContainerStatuses) == 0 {
		p.Ready = false
	}
	if i.Metadata.DeletionTimestamp != nil {
		p.State, p.Ready = "Terminating", false
	}
	return p
}

// warnings are the last events of each pod that are not normal.
func (c Cluster) warnings(ctx context.Context) map[string][]string {
	out, ok := c.kubectl(ctx, "get", "events", "--field-selector", "type=Warning,involvedObject.kind=Pod", "--sort-by=.lastTimestamp", "-o", "json")
	var list struct {
		Items []struct {
			Reason, Message string
			InvolvedObject  struct{ Name string }
		}
	}
	if !ok || json.Unmarshal([]byte(out), &list) != nil {
		return nil
	}
	by := map[string][]string{}
	for _, e := range list.Items {
		name, text := e.InvolvedObject.Name, e.Reason+": "+cut(e.Message, 300)
		if !slices.Contains(by[name], text) {
			by[name] = append(by[name], text)
		}
		by[name] = by[name][max(0, len(by[name])-5):]
	}
	return by
}
