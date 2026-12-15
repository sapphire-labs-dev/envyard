package execx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

const (
	// crashes is how many times a container starts again before it is given up, and crashesAfter how many of them with
	// the infrastructure up: it may be what the others were missing.
	crashes      = 3
	crashesAfter = 2
	// stuckFor is how long a pod may be unable to pull its image or find room before it is given up.
	stuckFor = 45 * time.Second
	// pollEvery is how often the cluster is asked.
	pollEvery = 300 * time.Millisecond
	// logLines of a container go with an error.
	logLines = 40
	// maxLog is a limit for lines that are very long, in bytes.
	maxLog = 8000
)

// item has the fields of a deployment or a pod that tell how a rollout goes.
type item struct {
	Kind     string
	Metadata struct {
		Name, CreationTimestamp, DeletionTimestamp string
		Generation                                 int64
		Labels                                     map[string]string
	}
	Status struct {
		ObservedGeneration                           int64
		Replicas, UpdatedReplicas, AvailableReplicas int
		Conditions                                   []struct{ Type, Status, Reason, Message string }
		ContainerStatuses                            []struct {
			RestartCount int
			ImageID      string
			State        containerState
			LastState    containerState
		}
	}
}

type containerState struct {
	Waiting    *struct{ Reason, Message string }
	Terminated *struct {
		Reason   string
		ExitCode int
	}
}

// problem is why a pod is not ready. One that is final does not go away by waiting.
type problem struct {
	what     string
	final    bool
	stuck    bool // final when it lasts
	restarts int  // of a container that is not running now
}

func ready(d item) bool {
	s := d.Status
	return s.ObservedGeneration >= d.Metadata.Generation && s.UpdatedReplicas > 0 && s.Replicas == s.UpdatedReplicas &&
		s.AvailableReplicas == s.UpdatedReplicas
}

// podOf is the newest pod of a deployment.
func podOf(deployment string, items []item) (item, bool) {
	var out item
	for _, i := range items {
		if i.Kind == "Pod" && i.Metadata.Labels[k8s.LabelApp] == deployment && i.Metadata.DeletionTimestamp == "" &&
			i.Metadata.CreationTimestamp >= out.Metadata.CreationTimestamp {
			out = i
		}
	}
	return out, out.Kind != ""
}

func problemOf(p item) problem {
	for _, c := range p.Status.Conditions {
		if c.Type == "PodScheduled" && c.Status == "False" {
			return problem{what: "there is no room for it in the cluster: " + c.Message, stuck: true}
		}
	}
	for _, c := range p.Status.ContainerStatuses {
		ended := ""
		for _, s := range []containerState{c.State, c.LastState} {
			if s.Terminated != nil && ended == "" {
				if ended = fmt.Sprintf("it ended with exit code %d", s.Terminated.ExitCode); s.Terminated.Reason == "OOMKilled" {
					ended = "it used more memory than its limit (resources.memory)"
				}
			}
		}
		if c.RestartCount > 0 {
			ended += fmt.Sprintf(" and was started again %d time(s)", c.RestartCount)
		}
		if w := c.State.Waiting; w != nil {
			switch w.Reason {
			case "InvalidImageName", "ErrImageNeverPull", "CreateContainerConfigError", "CreateContainerError", "RunContainerError":
				return problem{what: w.Reason + ": " + w.Message, final: true}
			case "ImagePullBackOff", "ErrImagePull":
				return problem{what: "its image cannot be pulled: " + w.Message, stuck: true}
			}
		}
		if ended != "" {
			p := problem{what: ended}
			if c.State.Waiting != nil || c.State.Terminated != nil {
				p.restarts = c.RestartCount
			}
			return p
		}
	}
	return problem{}
}

// WaitRollouts waits until the deployments are ready. It gives up when the timeout passes without one more of them being
// ready, or when one will not be by waiting more; the error has the end of its log.
func (c Cluster) WaitRollouts(ctx context.Context, deployments []string, timeout time.Duration) error {
	start := time.Now()
	progress := start
	left := slices.Clone(deployments)
	stuck := map[string]time.Time{}
	before := map[string]int{} // restarts by the time the infrastructure was up
	for {
		items, err := c.rolloutItems(ctx)
		if err != nil {
			return err
		}
		roles := map[string]string{}
		for _, i := range items {
			if i.Kind != "Deployment" {
				continue
			}
			roles[i.Metadata.Name] = i.Metadata.Labels[k8s.LabelRole]
			if ready(i) && slices.Contains(left, i.Metadata.Name) {
				left = slices.DeleteFunc(left, func(d string) bool { return d == i.Metadata.Name })
				progress = time.Now()
				say(c.Out, "  %s is ready (%.0fs)", i.Metadata.Name, time.Since(start).Seconds())
			}
		}
		if len(left) == 0 {
			return nil
		}
		// a service may be ending because of an infrastructure that is not up yet
		infraUp := !slices.ContainsFunc(left, func(d string) bool { return roles[d] == "infra" })
		late := time.Since(progress) > timeout
		for _, d := range left {
			pod, ok := podOf(d, items)
			p := problem{}
			if ok {
				p = problemOf(pod)
			}
			if !p.stuck {
				delete(stuck, d)
			} else if _, seen := stuck[d]; !seen {
				stuck[d] = time.Now()
			}
			if _, seen := before[d]; !seen && infraUp {
				before[d] = p.restarts
			}
			ofInfra := roles[d] == "infra"
			crashing := p.restarts >= crashes && (ofInfra || (infraUp && p.restarts-before[d] >= crashesAfter))
			if p.final || crashing || (p.stuck && time.Since(stuck[d]) > stuckFor) {
				return c.notReady(ctx, d, pod, p, "")
			}
		}
		if late { // the infrastructure first: it may be the cause of the others
			slices.SortStableFunc(left, func(a, b string) int { return b2i(roles[b] == "infra") - b2i(roles[a] == "infra") })
			pod, _ := podOf(left[0], items)
			others := ""
			if len(left) > 1 {
				others = "; also not ready: " + strings.Join(left[1:], ", ")
			}
			return c.notReady(ctx, left[0], pod, problemOf(pod), fmt.Sprintf(" after %s%s", timeout, others))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollEvery):
		}
	}
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

func (c Cluster) rolloutItems(ctx context.Context) ([]item, error) {
	out, ok := c.kubectl(ctx, "get", "deployments,pods", "-o", "json")
	var list struct{ Items []item }
	if err := json.Unmarshal([]byte(out), &list); !ok || err != nil {
		return nil, model.Errorf("cannot see the state of the cluster %s: %s", c.Name, cut(out, 500))
	}
	return list.Items, nil
}

// kubectl runs a command that only reads, without showing it.
func (c Cluster) kubectl(ctx context.Context, args ...string) (string, bool) {
	out, err := c.command(ctx, "kubectl", c.Args(args...)...).Output()
	if exit := (*exec.ExitError)(nil); errors.As(err, &exit) {
		return strings.TrimSpace(string(exit.Stderr)), false
	}
	return strings.TrimSpace(string(out)), err == nil
}

// notReady says why a deployment is not ready, with the end of its log or, without one, what Kubernetes says of it.
func (c Cluster) notReady(ctx context.Context, deployment string, pod item, p problem, when string) error {
	name := pod.Metadata.Name
	what := p.what
	if what == "" {
		what = "it runs, but its health check does not pass"
	}
	if name == "" {
		return model.Errorf("%s is not ready%s: it has no pod", deployment, when)
	}
	msg := fmt.Sprintf("%s is not ready%s: %s", deployment, when, what)
	if log := c.log(ctx, pod, logLines); log != "" {
		return model.Errorf("%s\n--- end of its log ---\n%s", msg, log)
	}
	if events := c.events(ctx, name); events != "" {
		return model.Errorf("%s\n--- events ---\n%s", msg, events)
	}
	return model.Errorf("%s (its log is empty)", msg)
}

// log is the end of what a pod wrote; when its container has just started again, of what it wrote before that.
func (c Cluster) log(ctx context.Context, pod item, lines int) string {
	args := []string{"logs", pod.Metadata.Name, "--tail=400"}
	for _, s := range pod.Status.ContainerStatuses {
		if s.RestartCount > 0 && s.State.Waiting == nil && s.State.Terminated == nil {
			if out := c.logs(ctx, append(args, "--previous")...); out != "" {
				return endOf(out, lines)
			}
		}
	}
	return endOf(c.logs(ctx, args...), lines)
}

// stackFrame is a line of a Java stack trace that says where, not what.
var stackFrame = regexp.MustCompile(`^\s+(at \S+\(.*|\.\.\. \d+ (common frames omitted|more))`)

// endOf is the last lines of a log, without the frames of its stack traces: the causes between them are what helps.
func endOf(log string, lines int) string {
	all := slices.DeleteFunc(strings.Split(strings.ReplaceAll(log, "\r\n", "\n"), "\n"), stackFrame.MatchString)
	return cutStart(strings.Join(all[max(0, len(all)-lines):], "\n"), maxLog)
}

// logs is "" when there are none: the cluster keeps only those of the last containers.
func (c Cluster) logs(ctx context.Context, args ...string) string {
	out, ok := c.kubectl(ctx, args...)
	if !ok || strings.HasPrefix(out, "unable to retrieve container logs") {
		return ""
	}
	return out
}

// ServiceLog is the end of the log of a service of the flow.
func (c Cluster) ServiceLog(ctx context.Context, service string, lines int) string {
	items, err := c.rolloutItems(ctx)
	if err != nil {
		return ""
	}
	pod, ok := podOf(service, items)
	if !ok {
		return ""
	}
	return c.log(ctx, pod, lines)
}

// maxScenarioLog is how much of a log goes with a scenario, in bytes: the end of it.
const maxScenarioLog = 60_000

// LogSince is what a service wrote since a moment, each line with its time.
func (c Cluster) LogSince(ctx context.Context, service string, since time.Time) string {
	items, err := c.rolloutItems(ctx)
	if err != nil {
		return ""
	}
	pod, ok := podOf(service, items)
	if !ok {
		return ""
	}
	since = since.Add(-time.Second) // the clocks of the cluster and of this machine are not the same one
	args := []string{"logs", pod.Metadata.Name, "--timestamps", "--since-time=" + since.UTC().Format(time.RFC3339)}
	return cutStart(c.logs(ctx, args...), maxScenarioLog)
}

// Digests are the images that the pods of the services run, as "sha256:...", by service.
func (c Cluster) Digests(ctx context.Context) (map[string]string, error) {
	items, err := c.rolloutItems(ctx)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for _, i := range items {
		name := i.Metadata.Labels[k8s.LabelApp]
		pod, ok := podOf(name, items)
		if i.Kind != "Pod" || !ok || len(pod.Status.ContainerStatuses) == 0 {
			continue
		}
		if _, digest, ok := strings.Cut(pod.Status.ContainerStatuses[0].ImageID, "sha256:"); ok {
			out[name] = "sha256:" + digest
		}
	}
	return out, nil
}

func (c Cluster) events(ctx context.Context, pod string) string {
	out, ok := c.kubectl(ctx, "get", "events", "--field-selector", "type=Warning,involvedObject.name="+pod,
		"-o", `jsonpath={range .items[*]}{.reason}{": "}{.message}{"\n"}{end}`)
	if !ok {
		return ""
	}
	return cutStart(out, 2000)
}

// SaveLogs writes the logs of the services, one file each, into dir, as hide leaves them. It returns how many it could
// write.
func (c Cluster) SaveLogs(ctx context.Context, services []string, dir string, hide func(string) string) (int, error) {
	if err := os.RemoveAll(dir); err != nil {
		return 0, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return 0, err
	}
	n := 0
	for _, s := range services {
		out := c.logs(ctx, "logs", "deployment/"+s)
		if before := c.logs(ctx, "logs", "deployment/"+s, "--previous"); before != "" {
			out = before + "\n--- it started again here ---\n" + out
		}
		if out == "" {
			continue
		}
		if err := os.WriteFile(filepath.Join(dir, s+".log"), []byte(hide(out)+"\n"), 0o644); err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}

func cut(s string, limit int) string {
	if len(s) > limit {
		return strings.ToValidUTF8(s[:limit], "") + "..."
	}
	return s
}

// cutStart keeps the end of a text.
func cutStart(s string, limit int) string {
	if len(s) > limit {
		return "..." + strings.ToValidUTF8(s[len(s)-limit:], "")
	}
	return s
}
