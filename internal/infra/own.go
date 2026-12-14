package infra

import (
	"fmt"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// own is a piece of infrastructure that the workspace declares: any image with a port.
type own struct {
	name string
	dir  string // of the workspace: its files are relative to it
	spec model.InfraSpec
}

func (o own) Name() string        { return o.name }
func (own) OutputNames() []string { return []string{"host", "port", "url"} }

func (o own) Outputs(string, string) map[string]string {
	return map[string]string{
		"host": o.name,
		"port": fmt.Sprint(o.spec.Port),
		"url":  fmt.Sprintf("http://%s:%d", o.name, o.spec.Port),
	}
}

// Resources run the image. Files that cannot be read are left out: Validate says which.
func (o own) Resources([]string) []k8s.Object {
	memory := o.spec.Memory
	if memory == "" {
		memory = "512Mi"
	}
	c := container(o.name, o.spec.Image, o.spec.Port, o.spec.Env, o.spec.Args, memory)
	if o.spec.Health != "" {
		c["readinessProbe"] = k8s.Object{"httpGet": k8s.Object{"path": o.spec.Health, "port": o.spec.Port}, "periodSeconds": 3}
	}
	var out []k8s.Object
	var volumes []any
	if len(o.spec.Files) > 0 {
		data := map[string]string{}
		var mounts []any
		for i, target := range model.SortedKeys(o.spec.Files) {
			key := fmt.Sprintf("file-%d", i)
			b, err := os.ReadFile(o.file(target))
			if err != nil {
				continue
			}
			data[key] = string(b)
			mounts = append(mounts, k8s.Object{"name": "files", "mountPath": target, "subPath": key, "readOnly": true})
		}
		name := o.name + "-files"
		out = append(out, k8s.ConfigMap(name, "infra", data))
		volumes = []any{k8s.Object{"name": "files", "configMap": k8s.Object{"name": name}}}
		c["volumeMounts"] = mounts
	}
	d := k8s.Deployment(o.name, "infra", o.name, c, volumes, nil)
	k8s.Pod(d)["imagePullSecrets"] = []any{k8s.Object{"name": k8s.PullSecret}}
	svc := k8s.Service(o.name, "infra", o.name, o.spec.Port, o.spec.Port, 0)
	spec := svc["spec"].(k8s.Object)
	for _, p := range o.spec.MorePorts {
		spec["ports"] = append(spec["ports"].([]any), k8s.Object{"name": fmt.Sprintf("p%d", p), "port": p, "targetPort": p})
	}
	return append(out, d, svc)
}

func (o own) file(target string) string {
	return filepath.Join(o.dir, filepath.FromSlash(o.spec.Files[target]))
}

// maxFiles is what Kubernetes takes in one ConfigMap.
const maxFiles = 1 << 20

var quantity = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?(Ki|Mi|Gi|k|M|G)?$`)

// Check says what is wrong with the infrastructure that the workspace declares.
func Check(lw *model.LoadedWorkspace) []string {
	var out []string
	for _, name := range model.SortedKeys(lw.Workspace.Infra) {
		o := own{name, lw.Root(), lw.Workspace.Infra[name]}
		errf := func(format string, a ...any) { out = append(out, fmt.Sprintf("infra."+name+": "+format, a...)) }
		if m := o.spec.Memory; m != "" && !quantity.MatchString(m) {
			errf("invalid memory '%s' (as in 512Mi or 1Gi)", m)
		}
		if _, ok := all[name]; ok {
			only := model.InfraSpec{Image: o.spec.Image, Memory: o.spec.Memory}
			if !reflect.DeepEqual(only, o.spec) {
				errf("Envyard has '%s': only its image and memory can be changed. For anything else, choose another name", name)
			}
			continue
		}
		if _, ok := lw.Services[name]; ok {
			errf("there is a service with this name")
		}
		if o.spec.Image == "" {
			errf("image is required")
		}
		seen := map[int]bool{}
		for _, p := range append([]int{o.spec.Port}, o.spec.MorePorts...) {
			if p < 1 || p > 65535 {
				errf("port must be from 1 to 65535 (got %d)", p)
			}
			if seen[p] {
				errf("port %d is there twice", p)
			}
			seen[p] = true
		}
		if h := o.spec.Health; h != "" && !strings.HasPrefix(h, "/") {
			errf("health is an HTTP path, as in /health (got '%s')", h)
		}
		total := 0
		for _, target := range model.SortedKeys(o.spec.Files) {
			if !path.IsAbs(target) {
				errf("files: '%s' must be an absolute path in the container", target)
			}
			b, err := os.ReadFile(o.file(target))
			if err != nil {
				errf("files: file not found: %s", o.spec.Files[target])
			}
			total += len(b)
		}
		if total > maxFiles*9/10 {
			errf("files: they have %d KB; the limit is 900 KB", total>>10)
		}
	}
	return out
}
