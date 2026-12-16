// Package k8s has tiny builders for the Kubernetes objects Envyard emits (plain maps → YAML).
package k8s

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"regexp"
	"strconv"
	"unicode/utf8"

	"gopkg.in/yaml.v3"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Object is a Kubernetes object (or any nested part of one).
type Object = map[string]any

// Names shared by every object Envyard emits.
const (
	// LabelApp names the service a pod belongs to.
	LabelApp = "app.kubernetes.io/name"
	// LabelRole is "service", "mock" or "infra".
	LabelRole = "envyard.io/role"
	// AnnotationFlow, on the namespace, names the deployed flow.
	AnnotationFlow = "envyard.io/flow"
	// AnnotationShape, on the namespace, identifies what the flow is made of (see render.Shape).
	AnnotationShape = "envyard.io/shape"
	// AnnotationEntrypoint, on the namespace, is the service and port that people call: orders:8080.
	AnnotationEntrypoint = "envyard.io/entrypoint"
	// PullSecret has the registry logins that pods of published images pull with.
	PullSecret = "envyard-registries"
	// FlowSecret has the environment variables of the pods that come from {{secret.NAME}}.
	FlowSecret = "envyard-secrets"
)

// NamespaceObject is the namespace that holds a flow, annotated with its name and its shape.
func NamespaceObject(namespace, flow, shape string) Object {
	return Object{
		"apiVersion": "v1",
		"kind":       "Namespace",
		"metadata":   Object{"name": namespace, "annotations": Object{AnnotationFlow: flow, AnnotationShape: shape}},
	}
}

// PullSecretObject holds registry logins (a .dockerconfigjson). It must not be written to a file or a log.
func PullSecretObject(dockerConfig []byte) Object {
	return Object{
		"apiVersion": "v1",
		"kind":       "Secret",
		"metadata":   Object{"name": PullSecret},
		"type":       "kubernetes.io/dockerconfigjson",
		"stringData": Object{".dockerconfigjson": string(dockerConfig)},
	}
}

// FlowSecretObject holds values that must not be written to a file or a log.
func FlowSecretObject(data map[string]string) Object {
	values := Object{}
	for k, v := range data {
		values[k] = v
	}
	return Object{
		"apiVersion": "v1",
		"kind":       "Secret",
		"metadata":   Object{"name": FlowSecret},
		"stringData": values,
	}
}

func metadata(name, role string) Object {
	return Object{
		"name":   name,
		"labels": Object{LabelApp: name, LabelRole: role},
	}
}

// EnvList converts a map to a container env list (sorted by name).
func EnvList(env map[string]string) []any {
	list := make([]any, 0, len(env))
	for _, k := range model.SortedKeys(env) {
		list = append(list, Object{"name": k, "value": env[k]})
	}
	return list
}

// Deployment is a single-container Deployment. selectorName is the pod label the Service selects.
func Deployment(name, role, selectorName string, container Object, volumes []any, podAnnotations map[string]string) Object {
	podMeta := Object{"labels": Object{LabelApp: selectorName, LabelRole: role}}
	if len(podAnnotations) > 0 {
		podMeta["annotations"] = podAnnotations
	}
	podSpec := Object{"containers": []any{container},
		// without this, a pod gets REDIS_PORT=tcp://... for each Service, and an app that reads REDIS_PORT would take it
		"enableServiceLinks": false}
	if len(volumes) > 0 {
		podSpec["volumes"] = volumes
	}
	return Object{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   metadata(name, role),
		"spec": Object{
			"replicas": 1,
			"selector": Object{"matchLabels": Object{LabelApp: selectorName}},
			"template": Object{"metadata": podMeta, "spec": podSpec},
		},
	}
}

// Service is a ClusterIP Service, or NodePort when nodePort > 0.
func Service(name, role, selectorName string, port, targetPort, nodePort int) Object {
	p := Object{"name": "main", "port": port, "targetPort": targetPort}
	typ := "ClusterIP"
	if nodePort > 0 {
		p["nodePort"] = nodePort
		typ = "NodePort"
	}
	return Object{
		"apiVersion": "v1",
		"kind":       "Service",
		"metadata":   metadata(name, role),
		"spec": Object{
			"type":     typ,
			"selector": Object{LabelApp: selectorName},
			"ports":    []any{p},
		},
	}
}

// AddPorts makes a Service take other ports to the same ones of its pods.
func AddPorts(service Object, ports ...int) {
	spec := service["spec"].(Object)
	for _, p := range ports {
		spec["ports"] = append(spec["ports"].([]any), Object{"name": fmt.Sprintf("p%d", p), "port": p, "targetPort": p})
	}
}

// ConfigMap is a ConfigMap with string data.
func ConfigMap(name, role string, data map[string]string) Object {
	d := Object{}
	for k, v := range data {
		d[k] = v
	}
	return Object{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata":   metadata(name, role),
		"data":       d,
	}
}

// Files is a ConfigMap with files, and the volume that has them by their path.
func Files(name, role string, files map[string][]byte) (configMap, volume Object) {
	text, binary := Object{}, Object{}
	var items []any
	for i, path := range model.SortedKeys(files) {
		key := fmt.Sprintf("file-%d", i) // a key cannot have a slash
		if utf8.Valid(files[path]) {
			text[key] = string(files[path])
		} else {
			binary[key] = base64.StdEncoding.EncodeToString(files[path])
		}
		items = append(items, Object{"key": key, "path": path})
	}
	configMap = Object{"apiVersion": "v1", "kind": "ConfigMap", "metadata": metadata(name, role), "data": text}
	if len(binary) > 0 {
		configMap["binaryData"] = binary
	}
	return configMap, Object{"name": "files", "configMap": Object{"name": name, "items": items}}
}

// Resources requests half the memory limit and next to no CPU, whatever its limit: more pods fit on a laptop, where only
// one or two of them work at a time, and runaway JVMs are capped.
func Resources(memory, cpu string) Object {
	req := Object{"memory": halfOf(memory), "cpu": "50m"}
	lim := Object{"memory": memory}
	if cpu != "" {
		lim["cpu"] = cpu
		if m := quantity.FindStringSubmatch(cpu); m != nil && m[2] == "m" {
			if n, _ := strconv.Atoi(m[1]); n < 50 { // a request cannot be over the limit
				req["cpu"] = cpu
			}
		}
	}
	return Object{"requests": req, "limits": lim}
}

// Recreate makes a Deployment stop its pod before it starts the new one. With one replica, Kubernetes would otherwise keep
// the old one until the new one is ready, and wait forever when the two do not fit.
func Recreate(deployment Object) {
	deployment["spec"].(Object)["strategy"] = Object{"type": "Recreate"}
}

var quantity = regexp.MustCompile(`^(\d+)([A-Za-z]*)$`)

func halfOf(q string) string {
	m := quantity.FindStringSubmatch(q)
	if m == nil {
		return q
	}
	n, _ := strconv.Atoi(m[1])
	if n/2 < 1 {
		return "1" + m[2]
	}
	return strconv.Itoa(n/2) + m[2]
}

// Into puts objects in a namespace, all but the namespaces themselves.
func Into(namespace string, objects ...Object) []Object {
	for _, o := range objects {
		if Kind(o) == "Namespace" {
			continue
		}
		o["metadata"].(Object)["namespace"] = namespace
		subjects, _ := o["subjects"].([]any)
		for _, s := range subjects {
			s.(Object)["namespace"] = namespace
		}
	}
	return objects
}

// ToYAML serializes objects as a multi-document YAML stream.
func ToYAML(objects []Object) (string, error) {
	var buf bytes.Buffer
	for i, o := range objects {
		if i > 0 {
			buf.WriteString("---\n")
		}
		enc := yaml.NewEncoder(&buf)
		enc.SetIndent(2)
		if err := enc.Encode(o); err != nil {
			return "", err
		}
		_ = enc.Close()
	}
	return buf.String(), nil
}

// Kind returns an object's kind.
func Kind(o Object) string { s, _ := o["kind"].(string); return s }

// Name returns an object's metadata.name.
func Name(o Object) string {
	m, _ := o["metadata"].(Object)
	s, _ := m["name"].(string)
	return s
}

// Role returns an object's role: "service", "mock", "infra"... or "" for those without one.
func Role(o Object) string {
	m, _ := o["metadata"].(Object)
	labels, _ := m["labels"].(Object)
	s, _ := labels[LabelRole].(string)
	return s
}

// Annotation returns an annotation of an object.
func Annotation(o Object, name string) string {
	m, _ := o["metadata"].(Object)
	notes, _ := m["annotations"].(Object)
	s, _ := notes[name].(string)
	return s
}

// Pod returns the pod spec of a Deployment.
func Pod(deployment Object) Object {
	return deployment["spec"].(Object)["template"].(Object)["spec"].(Object)
}
