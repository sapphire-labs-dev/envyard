// Package render turns a plan into Kubernetes objects. Pure: no cluster access.
package render

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/contract"
	"github.com/sapphire-labs-dev/envyard/internal/infra"
	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/plan"
	stubs "github.com/sapphire-labs-dev/envyard/internal/wiremock"
)

const (
	// EntrypointNodePort is the node port mapped to the host by the kind config.
	EntrypointNodePort = 30080
	// WireMockImage serves the stubs of services mocked with WireMock.
	WireMockImage = "wiremock/wiremock:3.9.1"
	// PrismImage serves the mocks generated from an OpenAPI document.
	PrismImage = "stoplight/prism:5"
)

// Options configure Render.
type Options struct {
	// Images says which image each real service has behind its tag (an id or a digest). It is stamped on the pods, so that
	// they are replaced when the tag has another image, and only then.
	Images map[string]string
	// RuntimeImage, when set, puts a recording proxy in front of every service (real or mock) and
	// deploys the agent (needed by `envyard test`).
	RuntimeImage string
	// NoNodePort leaves the entrypoint inside the cluster: its port is one for the whole cluster, so flows in other
	// namespaces cannot have it too.
	NoNodePort bool
}

// Render builds every object of the plan. The first one is the namespace.
func Render(lw *model.LoadedWorkspace, p *plan.Plan, opt Options) ([]k8s.Object, error) {
	out, err := objects(lw, p, opt)
	if err != nil {
		return nil, err
	}
	ns := lw.Workspace.Cluster.Namespace
	namespace := k8s.NamespaceObject(ns, p.Flow, shape(lw.Root(), out))
	if p.Entrypoint != "" {
		annotations := namespace["metadata"].(k8s.Object)["annotations"].(k8s.Object)
		annotations[k8s.AnnotationEntrypoint] = fmt.Sprintf("%s:%d", p.Entrypoint, lw.MustService(p.Entrypoint).Manifest.Port)
	}
	return append([]k8s.Object{namespace}, k8s.Into(ns, out...)...), nil
}

// shape identifies what cannot change by applying the objects over those of another run: which ones there are (what is
// no longer needed would keep running, and reading messages) and the infrastructure (a database that is up does not run
// its initialization again). The workspace is part of it: another one may have a flow with the same name.
func shape(root string, objs []k8s.Object) string {
	h := sha256.New()
	fmt.Fprintln(h, root)
	for _, o := range objs {
		fmt.Fprintln(h, k8s.Kind(o), k8s.Name(o))
		if k8s.Role(o) == "infra" {
			b, _ := json.Marshal(o) // the keys are sorted
			fmt.Fprintln(h, string(b))
		}
	}
	return fmt.Sprintf("%x", h.Sum(nil)[:8])
}

func objects(lw *model.LoadedWorkspace, p *plan.Plan, opt Options) ([]k8s.Object, error) {
	var out []k8s.Object
	if opt.RuntimeImage != "" {
		more, err := agent(lw, p, opt.RuntimeImage)
		if err != nil {
			return nil, err
		}
		out = append(out, more...)
	}

	for _, name := range model.SortedKeys(p.Infra) {
		c, err := infra.In(lw, name)
		if err != nil {
			return nil, err
		}
		objs := c.Resources(p.Infra[name])
		if f, ok := infra.As[infra.Fronted](c); ok && opt.RuntimeImage != "" {
			objs = inFront(objs, f.Front(), opt.RuntimeImage)
		}
		out = append(out, objs...)
	}

	for _, ps := range p.Services {
		s := lw.MustService(ps.Name)
		nodePort := 0
		if ps.Name == p.Entrypoint && !opt.NoNodePort {
			nodePort = EntrypointNodePort
		}
		var objs []k8s.Object
		var err error
		switch ps.Mode {
		case plan.Local, plan.Image:
			objs, err = realService(lw, s, ps, nodePort, opt)
		case plan.MockWireMock:
			objs, err = wiremock(s, nodePort)
		case plan.MockOpenAPI:
			objs, err = prism(s, nodePort)
		}
		if err != nil {
			return nil, err
		}
		if opt.RuntimeImage != "" && !s.Manifest.Worker {
			objs = withProxy(objs, proxied{s.Name, "proxy", s.Manifest.Port, morePorts(s, ps), nodePort, ""}, opt.RuntimeImage)
		}
		out = append(out, objs...)
	}
	return out, nil
}

// Base returns what has to run before the services: the namespace, the agent and the infrastructure.
func Base(objs []k8s.Object) []k8s.Object {
	var out []k8s.Object
	for _, o := range objs {
		switch k8s.Role(o) {
		case "service", "mock", "proxy":
		default:
			out = append(out, o)
		}
	}
	return out
}

// KindConfig maps the entrypoint node port to hostPort on the machine, only for this machine: kind would open it to
// the whole network.
// With registry, containerd reads per-host mirror settings from /etc/containerd/certs.d (filled by `up`).
func KindConfig(hostPort int, registry bool) string {
	cfg := fmt.Sprintf(`kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
    extraPortMappings:
      - containerPort: %d
        hostPort: %d
        listenAddress: "127.0.0.1"
        protocol: TCP
`, EntrypointNodePort, hostPort)
	if registry {
		cfg += `containerdConfigPatches:
  - |-
    [plugins."io.containerd.grpc.v1.cri".registry]
      config_path = "/etc/containerd/certs.d"
`
	}
	return cfg
}

// ResolveEnv is the final env of a real service: static env, then infra outputs, then service outputs.
func ResolveEnv(lw *model.LoadedWorkspace, s *model.LoadedService) (map[string]string, error) {
	m := s.Manifest
	env := map[string]string{}
	for k, v := range m.Env {
		env[k] = v
	}
	for _, cap := range model.SortedKeys(m.Requires.Infra) {
		req := m.Requires.Infra[cap]
		c, err := infra.In(lw, cap)
		if err != nil {
			return nil, err
		}
		outputs := c.Outputs(s.Name, req.Database)
		for _, k := range model.SortedKeys(req.Env) {
			v, err := infra.Render(req.Env[k], outputs, fmt.Sprintf("%s -> requires.infra.%s.env.%s", s.Name, cap, k))
			if err != nil {
				return nil, err
			}
			env[k] = v
		}
	}
	for _, dep := range model.SortedKeys(m.Requires.Services) {
		d, err := lw.Service(dep)
		if err != nil {
			return nil, err
		}
		// same DNS name whether the dependency is real or mocked
		outputs := infra.ServiceOutputs(dep, d.Manifest.Port)
		req := m.Requires.Services[dep]
		for _, k := range model.SortedKeys(req.Env) {
			v, err := infra.Render(req.Env[k], outputs, fmt.Sprintf("%s -> requires.services.%s.env.%s", s.Name, dep, k))
			if err != nil {
				return nil, err
			}
			env[k] = v
		}
	}
	return env, nil
}

func realService(lw *model.LoadedWorkspace, s *model.LoadedService, ps plan.Service, nodePort int, opt Options) ([]k8s.Object, error) {
	m := s.Manifest
	if m.Worker {
		return worker(lw, s, ps, opt)
	}
	probe := k8s.Object{"tcpSocket": k8s.Object{"port": m.ProbePort()}}
	if m.Health != "" {
		probe = k8s.Object{"httpGet": k8s.Object{"path": m.Health, "port": m.ProbePort()}}
	}
	probe["initialDelaySeconds"] = 1
	probe["periodSeconds"] = 2
	probe["failureThreshold"] = 30 // a busy laptop must not take a service out

	env, err := ResolveEnv(lw, s)
	if err != nil {
		return nil, err
	}
	c := k8s.Object{
		"name":            s.Name,
		"image":           ps.Image,
		"imagePullPolicy": pullPolicy(ps.Mode),
		"ports":           []any{k8s.Object{"containerPort": m.Port}},
		"readinessProbe":  probe,
		"resources":       k8s.Resources(m.Resources.Memory, m.Resources.CPU),
	}
	if len(env) > 0 {
		c["env"] = k8s.EnvList(env)
	}
	svc := k8s.Service(s.Name, "service", s.Name, m.Port, m.Port, nodePort)
	k8s.AddPorts(svc, m.InnerPorts()...)
	out, err := serviceDeployment(lw, s, ps, c, opt)
	return append(out, svc), err
}

// workerReadySeconds is how long a worker has to stay up to count as ready: without a port there is nothing
// to probe, and one that crashes on startup must fail the rollout.
const workerReadySeconds = 5

// worker is a real service without an HTTP port: no probe, no proxy and, unless it has metrics, no Service.
func worker(lw *model.LoadedWorkspace, s *model.LoadedService, ps plan.Service, opt Options) ([]k8s.Object, error) {
	env, err := ResolveEnv(lw, s)
	if err != nil {
		return nil, err
	}
	c := k8s.Object{
		"name":            s.Name,
		"image":           ps.Image,
		"imagePullPolicy": pullPolicy(ps.Mode),
		"resources":       k8s.Resources(s.Manifest.Resources.Memory, s.Manifest.Resources.CPU),
	}
	if len(env) > 0 {
		c["env"] = k8s.EnvList(env)
	}
	out, err := serviceDeployment(lw, s, ps, c, opt)
	if err != nil {
		return nil, err
	}
	out[len(out)-1]["spec"].(k8s.Object)["minReadySeconds"] = workerReadySeconds
	if port := s.Manifest.Metrics.Port; port != 0 {
		out = append(out, k8s.Service(s.Name, "service", s.Name, port, port, 0))
	}
	return out, nil
}

// serviceDeployment runs the container of a real service; its files, if any, go first. Published images are pulled with
// the logins the engine puts in the cluster; without the secret, the pull is anonymous.
func serviceDeployment(lw *model.LoadedWorkspace, s *model.LoadedService, ps plan.Service, c k8s.Object, opt Options) ([]k8s.Object, error) {
	notes := map[string]string{}
	if id := opt.Images[s.Name]; id != "" {
		notes["envyard.io/image"] = id
	}
	var out []k8s.Object
	var volumes []any
	if len(s.Manifest.Files) > 0 {
		files, err := ServiceFiles(lw, s)
		if err != nil {
			return nil, err
		}
		data, sum := map[string]string{}, sha256.New()
		var mounts []any
		for i, target := range model.SortedKeys(files) {
			key := fmt.Sprintf("file-%d", i)
			data[key] = files[target]
			fmt.Fprintln(sum, target, files[target])
			mounts = append(mounts, k8s.Object{"name": "files", "mountPath": target, "subPath": key, "readOnly": true})
		}
		name := s.Name + filesSuffix
		out = append(out, k8s.ConfigMap(name, "service", data))
		volumes = []any{k8s.Object{"name": "files", "configMap": k8s.Object{"name": name}}}
		c["volumeMounts"] = mounts
		notes["envyard.io/files"] = fmt.Sprintf("%x", sum.Sum(nil)[:8]) // a pod that is up would keep the old ones
	}
	d := k8s.Deployment(s.Name, "service", s.Name, c, volumes, notes)
	k8s.Recreate(d)
	if ps.Mode == plan.Image || ps.Mode == plan.Local {
		pod := k8s.Pod(d)
		pod["imagePullSecrets"] = []any{k8s.Object{"name": k8s.PullSecret}}
	}
	return append(out, d), nil
}

// filesSuffix ends the name of the ConfigMap with the files of a service.
const filesSuffix = "-files"

// ServiceFiles are the files of a service, by their path in the container, with the addresses that they ask for.
// {{secret.NAME}} stays as it is.
func ServiceFiles(lw *model.LoadedWorkspace, s *model.LoadedService) (map[string]string, error) {
	values := map[string]string{}
	for name, req := range s.Manifest.Requires.Infra {
		c, err := infra.In(lw, name)
		if err != nil {
			return nil, err
		}
		for k, v := range c.Outputs(s.Name, req.Database) {
			values["infra."+name+"."+k] = v
		}
	}
	for name := range s.Manifest.Requires.Services {
		d, err := lw.Service(name)
		if err != nil {
			return nil, err
		}
		for k, v := range infra.ServiceOutputs(name, d.Manifest.Port) {
			values["services."+name+"."+k] = v
		}
	}
	out := map[string]string{}
	for _, target := range model.SortedKeys(s.Manifest.Files) {
		b, err := os.ReadFile(s.Resolve(s.Manifest.Files[target]))
		if err != nil {
			return nil, model.Errorf("%s: files: %v", s.Name, err)
		}
		if out[target], err = infra.RenderFile(string(b), values, s.Name+" -> "+s.Manifest.Files[target]); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// pullPolicy keeps local builds, which are loaded into the nodes, and pulls published tags again on every
// rollout, since tags such as main or pr-42 move.
func pullPolicy(m plan.Mode) string {
	if m == plan.Local {
		return "IfNotPresent"
	}
	return "Always"
}

// proxied is what goes behind a proxy.
type proxied struct {
	name, role string
	port       int
	morePorts  []int  // go through without being recorded
	nodePort   int    // 0: only inside the cluster
	record     string // which requests to record; "": all
}

// morePorts are the other ports of a service. A mock has only the main one.
func morePorts(s *model.LoadedService, ps plan.Service) []int {
	if ps.Mode.IsMock() {
		return nil
	}
	return s.Manifest.MorePorts
}

// withProxy puts the recording proxy in front of a service (real, mock or SQS): "<svc>" (what callers use)
// -> proxy -> "<svc>-real" -> the pod. The proxy records requests and answers the scenario's Mock lines.
func withProxy(objs []k8s.Object, s proxied, image string) []k8s.Object {
	port := s.port
	rename(objs, s.name, s.name+"-real")
	for _, o := range objs {
		if k8s.Kind(o) == "Service" && k8s.Name(o) == s.name+"-real" {
			spec := o["spec"].(k8s.Object)
			spec["type"] = "ClusterIP"
			for _, p := range spec["ports"].([]any) {
				delete(p.(k8s.Object), "nodePort")
			}
		}
	}
	proxyName := s.name + "-proxy"
	pc := k8s.Object{
		"name":            "proxy",
		"image":           image,
		"imagePullPolicy": "IfNotPresent",
		"args":            []string{"proxy"},
		"env": k8s.EnvList(map[string]string{
			"TARGET": fmt.Sprintf("http://%s-real:%d", s.name, port),
			"RECORD": s.record,
			"TCP":    strings.Trim(fmt.Sprint(s.morePorts), "[]"),
			"LISTEN": fmt.Sprintf(":%d", port),
			"ADMIN":  fmt.Sprintf(":%d", agentapi.AdminPort),
		}),
		"ports":          []any{k8s.Object{"containerPort": port}, k8s.Object{"containerPort": agentapi.AdminPort}},
		"readinessProbe": k8s.Object{"httpGet": k8s.Object{"path": "/health", "port": agentapi.AdminPort}, "periodSeconds": 2},
		"resources":      k8s.Resources("64Mi", ""),
	}
	front := k8s.Service(s.name, s.role, proxyName, port, port, s.nodePort)
	spec := front["spec"].(k8s.Object)
	spec["ports"] = append(spec["ports"].([]any),
		k8s.Object{"name": "admin", "port": agentapi.AdminPort, "targetPort": agentapi.AdminPort})
	k8s.AddPorts(front, s.morePorts...)
	return append(objs, k8s.Deployment(proxyName, s.role, proxyName, pc, nil, nil), front)
}

// rename gives another name to a Service.
func rename(objs []k8s.Object, from, to string) {
	for _, o := range objs {
		if k8s.Kind(o) == "Service" && k8s.Name(o) == from {
			o["metadata"].(k8s.Object)["name"] = to
		}
	}
}

// inFront puts something between the services and a capability.
func inFront(objs []k8s.Object, f infra.Front, image string) []k8s.Object {
	if f.AgentPort == 0 {
		return withProxy(objs, proxied{name: f.Host, role: "infra", port: f.Port, record: f.Record}, image)
	}
	rename(objs, f.Host, f.Host+"-real")
	return append(objs, k8s.Service(f.Host, "infra", agentapi.AgentName, f.Port, f.AgentPort, 0))
}

// agent is the in-cluster helper of `envyard test`, allowed to list pods to identify callers.
func agent(lw *model.LoadedWorkspace, p *plan.Plan, image string) ([]k8s.Object, error) {
	env := map[string]string{"NAMESPACE": lw.Workspace.Cluster.Namespace}
	for name := range p.Infra {
		c, err := infra.In(lw, name)
		if err != nil {
			return nil, err
		}
		if u, ok := infra.As[infra.AgentUser](c); ok {
			maps.Copy(env, u.AgentEnv(p.ForInfra(lw, name)))
		}
	}
	c := k8s.Object{
		"name":            "agent",
		"image":           image,
		"imagePullPolicy": "IfNotPresent",
		"args":            []string{"agent"},
		"env":             k8s.EnvList(env),
		"ports":           []any{k8s.Object{"containerPort": agentapi.AgentPort}},
		"readinessProbe":  k8s.Object{"httpGet": k8s.Object{"path": "/health", "port": agentapi.AgentPort}, "periodSeconds": 2},
		"resources":       k8s.Resources("128Mi", ""),
	}
	dep := k8s.Deployment(agentapi.AgentName, "agent", agentapi.AgentName, c, nil, nil)
	podSpec := k8s.Pod(dep)
	podSpec["serviceAccountName"] = agentapi.AgentName

	meta := func() k8s.Object { return k8s.Object{"name": agentapi.AgentName} }
	return []k8s.Object{
		{"apiVersion": "v1", "kind": "ServiceAccount", "metadata": meta()},
		{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role", "metadata": meta(),
			"rules": []any{k8s.Object{"apiGroups": []string{""}, "resources": []string{"pods"}, "verbs": []string{"get", "list"}}}},
		{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding", "metadata": meta(),
			"roleRef":  k8s.Object{"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": agentapi.AgentName},
			"subjects": []any{k8s.Object{"kind": "ServiceAccount", "name": agentapi.AgentName}}},
		dep,
		k8s.Service(agentapi.AgentName, "agent", agentapi.AgentName, agentapi.AgentPort, agentapi.AgentPort, 0),
	}, nil
}

// wiremock answers with the stubs of the service. One that is external may have none: only the Mock lines answer.
func wiremock(s *model.LoadedService, nodePort int) ([]k8s.Object, error) {
	mockName := s.Name + "-mock"
	c := k8s.Object{
		"name":            "wiremock",
		"image":           WireMockImage,
		"imagePullPolicy": "IfNotPresent",
		"args":            []string{"--port", "8080", "--global-response-templating", "--disable-banner"},
		"ports":           []any{k8s.Object{"containerPort": 8080}},
		"readinessProbe":  k8s.Object{"tcpSocket": k8s.Object{"port": 8080}, "periodSeconds": 3},
		"resources":       k8s.Resources("256Mi", ""),
	}
	var out []k8s.Object
	var volumes []any
	if dir := s.Manifest.Mock.WireMock; dir != "" {
		files, err := stubs.Read(s.Resolve(dir))
		if err != nil {
			return nil, model.Errorf("%s: mock.wiremock: %v", s.Name, err)
		}
		config, volume := k8s.Files(mockName, "mock", files)
		out, volumes = append(out, config), append(volumes, volume)
		c["volumeMounts"] = []any{
			k8s.Object{"name": "files", "mountPath": "/home/wiremock/mappings", "subPath": stubs.Mappings},
			k8s.Object{"name": "files", "mountPath": "/home/wiremock/__files", "subPath": stubs.Files},
		}
		if !slices.ContainsFunc(model.SortedKeys(files), func(f string) bool { return strings.HasPrefix(f, stubs.Files+"/") }) {
			c["volumeMounts"] = c["volumeMounts"].([]any)[:1]
		}
	}
	return append(out, k8s.Deployment(mockName, "mock", mockName, c, volumes, nil),
		k8s.Service(s.Name, "mock", mockName, s.Manifest.Port, 8080, nodePort)), nil
}

func prism(s *model.LoadedService, nodePort int) ([]k8s.Object, error) {
	mockName := s.Name + "-mock"
	text, err := contract.OpenAPIText(contract.Of(s, s.Manifest.OpenAPIPath()))
	if err != nil {
		return nil, model.Errorf("%v", err)
	}
	const fileName = "openapi.yaml" // Prism goes by the extension; JSON is YAML too
	c := k8s.Object{
		"name":            "prism",
		"image":           PrismImage,
		"imagePullPolicy": "IfNotPresent",
		// multiprocess mode crashes on recent Node versions of the image (cluster.isPrimary)
		"args":           []string{"mock", "-h", "0.0.0.0", "-p", "4010", "--multiprocess=false", "/spec/" + fileName},
		"ports":          []any{k8s.Object{"containerPort": 4010}},
		"volumeMounts":   []any{k8s.Object{"name": "spec", "mountPath": "/spec"}},
		"readinessProbe": k8s.Object{"tcpSocket": k8s.Object{"port": 4010}, "periodSeconds": 3},
		"resources":      k8s.Resources("256Mi", ""),
	}
	return []k8s.Object{
		k8s.ConfigMap(mockName, "mock", map[string]string{fileName: text}),
		k8s.Deployment(mockName, "mock", mockName, c,
			[]any{k8s.Object{"name": "spec", "configMap": k8s.Object{"name": mockName}}}, nil),
		k8s.Service(s.Name, "mock", mockName, s.Manifest.Port, 4010, nodePort),
	}, nil
}
