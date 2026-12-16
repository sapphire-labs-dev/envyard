package scaffold

import (
	"cmp"
	"io/fs"
	"maps"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// Report is what was found in the folder of a service, and what somebody has to look at.
type Report struct {
	Manifest *Manifest
	Notes    []string
}

func (r *Report) note(text string) {
	if !slices.Contains(r.Notes, text) {
		r.Notes = append(r.Notes, text)
	}
}

// skipped are folders without anything that a person wrote for the service.
var skipped = []string{".git", ".idea", ".vscode", ".envyard", "target", "build", "out", "dist", "node_modules", "bin", "vendor", "test"}

// read are the files that may say something.
var read = []string{".java", ".kt", ".yml", ".yaml", ".json", ".properties", ".xml", ".gradle", ".kts", ".avsc", ".toml"}

const (
	maxRead  = 1 << 20
	maxFiles = 20_000
)

// files are those of a folder, by their path with slashes.
func files(dir string) map[string]string {
	out := map[string]string{}
	_ = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		switch {
		case err != nil:
			return nil
		case d.IsDir() && p != dir && slices.Contains(skipped, d.Name()):
			return fs.SkipDir
		case d.IsDir() || len(out) > maxFiles:
			return nil
		}
		name := d.Name()
		if !slices.Contains(read, path.Ext(name)) && !strings.HasPrefix(name, "Dockerfile") && name != "gradlew" {
			return nil
		}
		info, err := d.Info()
		if err != nil || !info.Mode().IsRegular() || info.Size() > maxRead {
			return nil
		}
		if data, err := os.ReadFile(p); err == nil {
			rel, _ := filepath.Rel(dir, p)
			out[filepath.ToSlash(rel)] = string(data)
		}
		return nil
	})
	return out
}

var (
	exposeLine   = regexp.MustCompile(`(?mi)^\s*EXPOSE\s+(\d+)`)
	contractLine = regexp.MustCompile(`(?m)^\s*"?(openapi|asyncapi|swagger)"?\s*:`)
)

// Detect reads the folder of a service. catalog are the services that the workspace has.
func Detect(dir string, catalog []string) *Report {
	r := &Report{Manifest: &Manifest{Env: map[string]string{}}}
	m := r.Manifest
	all := files(dir)
	s := readSpring(dir, all)
	m.Name = Name(cmp.Or(s.plain("spring.application.name"), filepath.Base(dir)))
	r.build(all, s)
	if s.is {
		r.spring(all, s, catalog)
	} else {
		m.Port = Found{"8080", Todo + ": its HTTP port was not found (worker: true, in place of it, if it has none)"}
		if e := exposeLine.FindStringSubmatch(all[cmp.Or(m.Dockerfile, "Dockerfile")]); e != nil {
			m.Port = Found{e[1], "EXPOSE of the Dockerfile"}
		}
		r.note("it is not a Spring Boot service: write by hand, in requires, the databases, topics and services that it needs")
	}
	r.contracts(all)
	return r
}

func (r *Report) build(all map[string]string, s *spring) {
	m := r.Manifest
	_, maven := all["pom.xml"]
	if s.is && maven {
		m.Build = Found{"jib", "pom.xml. Envyard brings jib: the project does not need to have it"}
		return
	}
	for _, name := range slices.Sorted(maps.Keys(all)) {
		if strings.HasPrefix(path.Base(name), "Dockerfile") {
			m.Build = Found{"dockerfile", name}
			if name != "Dockerfile" {
				m.Dockerfile = name
			}
			if strings.Contains(all[name], "build/libs") || strings.Contains(all[name], "target/") {
				r.note(name + " copies what another build leaves: that build has to run before, or both can be in a build of type command")
			}
			return
		}
	}
	if s.is && s.gradle {
		m.Build = Found{"gradle bootBuildImage --imageName={{image}}", ""}
		if _, ok := all["gradlew"]; ok {
			m.Build.Value = gradlew + " bootBuildImage --imageName={{image}}"
		}
		return
	}
	r.note("there is no pom.xml of Spring Boot, build.gradle or Dockerfile: say in image.build how to build it, or in image.repository which image to run")
}

// contracts finds the OpenAPI of the service, and the contracts of the topics that it publishes.
func (r *Report) contracts(all map[string]string) {
	m := r.Manifest
	var open, async, avro []string
	for _, name := range slices.Sorted(maps.Keys(all)) {
		switch path.Ext(name) {
		case ".yaml", ".yml", ".json":
			k := contractLine.FindStringSubmatch(all[name][:min(len(all[name]), 2000)])
			switch {
			case k == nil:
			case k[1] == "asyncapi":
				async = append(async, name)
			case k[1] == "openapi":
				open = append(open, name)
			default:
				r.note(name + " is Swagger 2.0, and Envyard reads OpenAPI 3")
			}
		case ".avsc":
			avro = append(avro, name)
		}
	}
	for i, t := range m.Publishes {
		if n := slices.IndexFunc(async, func(f string) bool { return strings.Contains(all[f], t.Name) }); n >= 0 {
			m.Publishes[i].Contract = "asyncapi: " + scalar(async[n])
			continue
		}
		n := slices.IndexFunc(avro, func(f string) bool { return squash(strings.TrimSuffix(path.Base(f), ".avsc")) == squash(t.Name) })
		if n >= 0 && t.Broker == "" {
			m.Publishes[i].Contract = "avro: " + scalar(avro[n])
		}
	}
	if len(open) == 0 || m.Worker.Value != "" {
		return
	}
	slices.SortStableFunc(open, func(a, b string) int { return cmp.Compare(ofOthers(a), ofOthers(b)) })
	m.OpenAPI = Found{Value: open[0]}
	if len(open) > 1 || ofOthers(open[0]) > 0 {
		m.OpenAPI.Where = Todo + ": check that it is what this service answers, not what it calls"
		r.note("check provides.http.openapi; these were found: " + strings.Join(open, ", "))
	}
}

// ofOthers tells, by its path, the contract of somebody that the service calls.
func ofOthers(file string) int {
	for _, w := range []string{"client", "external", "consumer", "third"} {
		if strings.Contains(strings.ToLower(file), w) {
			return 1
		}
	}
	return 0
}

// squash leaves a name without what people write in different ways: "order-created" and "OrderCreated".
func squash(s string) string { return notInName.ReplaceAllString(strings.ToLower(s), "") }

// who finds the service of the catalog that answers an address, by its host or by the name of the property.
func who(catalog []string, self, address, key string) string {
	if u, err := url.Parse(address); err == nil && u.Hostname() != self && slices.Contains(catalog, u.Hostname()) {
		return u.Hostname()
	}
	best := ""
	for _, name := range catalog {
		if name != self && strings.Contains(squash(key), squash(name)) && len(name) > len(best) {
			best = name
		}
	}
	return best
}

// onService is an address with the output of the manifest in place of its host. Its path stays.
func onService(address string) string {
	u, err := url.Parse(address)
	if err != nil {
		return "{{url}}"
	}
	return "{{url}}" + strings.TrimSuffix(u.EscapedPath(), "/")
}

// withoutTag is the repository of an image.
func withoutTag(image string) string {
	image, _, _ = strings.Cut(image, "@")
	if i := strings.LastIndex(image, ":"); i > strings.LastIndex(image, "/") {
		return image[:i]
	}
	return image
}
