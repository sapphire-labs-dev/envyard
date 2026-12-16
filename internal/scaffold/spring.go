package scaffold

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// gradlew is how the shell of this system runs the wrapper of Gradle.
var gradlew = map[bool]string{true: "gradlew.bat", false: "./gradlew"}[runtime.GOOS == "windows"]

// spring is what a Spring Boot project says of itself.
type spring struct {
	is     bool
	gradle bool
	build  string            // its pom.xml, with those of its parents, or its build.gradle
	props  map[string]string // as they are written, by key
	where  map[string]string // the file of each one
}

var (
	xmlComment = regexp.MustCompile(`(?s)<!--.*?-->`)
	managed    = regexp.MustCompile(`(?s)<dependencyManagement>.*?</dependencyManagement>`)
	parentTag  = regexp.MustCompile(`(?s)<parent>.*?</parent>`)
	relPath    = regexp.MustCompile(`<relativePath>\s*([^<\s]*)\s*</relativePath>`)
	ofProfile  = regexp.MustCompile(`^spring\.(profiles|config\.activate\.on-profile)$`)
	holder     = regexp.MustCompile(`\$\{([^${}:]+)(?::([^${}]*))?\}`)
	ownName    = regexp.MustCompile(`^\$\{([A-Z][A-Z0-9_]*)(:.*)?\}$`)
	jibImage   = regexp.MustCompile(`(?s)jib-maven-plugin.*?<to>.*?<image>\s*([^<$\s]+)\s*</image>`)
)

func readSpring(dir string, all map[string]string) *spring {
	s := &spring{props: map[string]string{}, where: map[string]string{}}
	for _, f := range []string{"build.gradle", "build.gradle.kts", "gradle/libs.versions.toml"} {
		if t, ok := all[f]; ok {
			s.build, s.gradle = s.build+t, true
		}
	}
	if pom, ok := all["pom.xml"]; ok {
		s.build, s.gradle = poms(dir, pom), false
	}
	if s.is = strings.Contains(s.build, "org.springframework.boot"); !s.is {
		return s
	}
	for _, base := range []string{"src/main/resources/", "src/main/resources/config/"} {
		for _, f := range []string{"bootstrap.yml", "bootstrap.yaml", "bootstrap.properties", "application.yml", "application.yaml", "application.properties"} {
			t, ok := all[base+f]
			if !ok {
				continue
			}
			got := fromYAML
			if strings.HasSuffix(f, ".properties") {
				got = fromProperties
			}
			for k, v := range got(t) {
				s.props[k], s.where[k] = v, f
			}
		}
	}
	return s
}

// poms joins a pom.xml and the parents that are in other folders, without what they only manage.
func poms(dir, pom string) string {
	out := ""
	for range 5 {
		pom = xmlComment.ReplaceAllString(pom, "")
		out += managed.ReplaceAllString(pom, "")
		parent := parentTag.FindString(pom)
		if parent == "" || strings.Contains(parent, "<relativePath/>") {
			break
		}
		rel := "../pom.xml"
		if m := relPath.FindStringSubmatch(parent); m != nil {
			rel = m[1]
		}
		file := filepath.Join(dir, filepath.FromSlash(rel))
		if st, err := os.Stat(file); err == nil && st.IsDir() {
			file = filepath.Join(file, "pom.xml")
		}
		data, err := os.ReadFile(file)
		if err != nil || rel == "" {
			break
		}
		dir, pom = filepath.Dir(file), string(data)
	}
	return out
}

func fromProperties(text string) map[string]string {
	out := map[string]string{}
	for _, l := range strings.Split(strings.ReplaceAll(strings.ReplaceAll(text, "\r\n", "\n"), "\\\n", ""), "\n") {
		l = strings.TrimSpace(l)
		if l == "" || l[0] == '#' || l[0] == '!' {
			continue
		}
		if i := strings.IndexAny(l, "=:"); i > 0 {
			out[strings.TrimSpace(l[:i])] = strings.TrimSpace(l[i+1:])
		}
	}
	return out
}

// fromYAML reads the documents that are for every profile.
func fromYAML(text string) map[string]string {
	out := map[string]string{}
	dec := yaml.NewDecoder(bytes.NewReader([]byte(text)))
	for {
		var doc any
		if dec.Decode(&doc) != nil {
			return out
		}
		one := map[string]string{}
		flatten("", doc, one)
		if !slices.ContainsFunc(slices.Collect(maps.Keys(one)), ofProfile.MatchString) {
			maps.Copy(out, one)
		}
	}
}

func flatten(prefix string, v any, out map[string]string) {
	switch v := v.(type) {
	case map[string]any:
		for k, x := range v {
			if prefix != "" {
				k = prefix + "." + k
			}
			flatten(k, x, out)
		}
	case []any:
		for i, x := range v {
			flatten(fmt.Sprintf("%s[%d]", prefix, i), x, out)
		}
	case nil:
	default:
		out[prefix] = fmt.Sprint(v)
	}
}

// resolve gives a value without its ${...}: what they are by default, or the property that they name.
func (s *spring) resolve(v string) string {
	for range 8 {
		next := holder.ReplaceAllStringFunc(v, func(h string) string {
			m := holder.FindStringSubmatch(h)
			if p, ok := s.props[m[1]]; ok && p != v {
				return p
			}
			return m[2]
		})
		if next == v {
			break
		}
		v = next
	}
	return v
}

func (s *spring) plain(key string) string { return s.resolve(s.props[key]) }

func (s *spring) has(deps ...string) bool {
	return slices.ContainsFunc(deps, func(d string) bool { return strings.Contains(s.build, d) })
}

// variable is the one that changes a property: the one that it names, or the one that Spring reads for it.
func (s *spring) variable(key string) string {
	if m := ownName.FindStringSubmatch(s.props[key]); m != nil {
		return m[1]
	}
	return strings.ToUpper(strings.NewReplacer("-", "", ".", "_", "[", "_", "]", "").Replace(key))
}

func (s *spring) keys() []string { return slices.Sorted(maps.Keys(s.props)) }

// first is a property, with where it is.
func (s *spring) first(key string) Found {
	if v := s.plain(key); v != "" {
		return Found{v, key + " of " + s.where[key]}
	}
	return Found{}
}

func (r *Report) spring(all map[string]string, s *spring, catalog []string) {
	m := r.Manifest
	m.Memory = "768Mi"
	m.Env["JAVA_TOOL_OPTIONS"] = "-XX:MaxRAMPercentage=75 -XX:+UseSerialGC -XX:TieredStopAtLevel=1"
	if i := jibImage.FindStringSubmatch(s.build); i != nil {
		m.Repository = Found{withoutTag(i[1]), "jib, in the pom.xml"}
	}
	r.springPort(s)
	r.springInfra(s)
	r.springKafka(s)
	r.springTopics(all, s)
	r.springCalls(s, catalog)
	if s.has("springdoc-openapi") {
		r.note("it writes its OpenAPI while it runs (springdoc): save the answer of /v3/api-docs as api/openapi.yaml and put it in provides.http.openapi, so that it can be mocked")
	}
	for _, name := range slices.Sorted(maps.Keys(all)) {
		if strings.HasPrefix(name, "src/main/resources/application-") {
			r.note("the settings of profiles (" + path.Base(name) + "...) were not read. SPRING_PROFILES_ACTIVE, in env, chooses a profile")
			break
		}
	}
}

func (r *Report) springPort(s *spring) {
	m := r.Manifest
	web := s.has("starter-web", "starter-jersey", "starter-graphql", "starter-data-rest", "springdoc")
	if !web || s.plain("spring.main.web-application-type") == "none" {
		m.Worker = Found{"true", "no web starter: it has no HTTP port"}
		return
	}
	m.Port = s.first("server.port")
	if n, err := strconv.Atoi(m.Port.Value); err != nil || n == 0 {
		m.Port = Found{"8080", "the default of Spring Boot"}
	}
	if !s.has("starter-actuator") {
		return
	}
	base := strings.TrimSuffix(cmp.Or(s.plain("management.endpoints.web.base-path"), "/actuator"), "/")
	m.Health = Found{base + "/health", "actuator"}
	if p := s.first("management.server.port"); p.Value != "" && p.Value != m.Port.Value && p.Value != "0" {
		m.HealthPort = p
		return
	}
	context := cmp.Or(s.plain("server.servlet.context-path"), s.plain("spring.webflux.base-path"))
	m.Health.Value = strings.TrimSuffix(context, "/") + m.Health.Value
}

var jdbcURL = regexp.MustCompile(`^jdbc:([a-z]+):(?:[a-z]+:)?//[^/]+/([^?;]*)(\?.*)?$`)

// springDatabases finds them by the properties with their address.
func (r *Report) springDatabases(s *spring) {
	for _, k := range s.keys() {
		u := jdbcURL.FindStringSubmatch(s.plain(k))
		if u == nil {
			continue
		}
		kind := map[string]string{"postgresql": "postgres", "mysql": "mysql", "mariadb": "mysql", "crate": "cratedb"}[u[1]]
		if kind == "" {
			r.note(k + " is a database that Envyard does not have (" + u[1] + "): it can be any image, in infra of the workspace")
			continue
		}
		n := r.Manifest.need(kind, k+" of "+s.where[k])
		if n.Database == "" {
			n.Database = u[2]
		} else if n.Database != u[2] {
			r.note("it uses two databases, " + n.Database + " and " + u[2] + ", and requires.infra has one for each service")
		}
		n.Env[s.variable(k)] = "{{jdbcUrl}}"
		if kind == "postgres" {
			n.Env[s.variable(k)] += u[3]
		}
		prefix := k[:strings.LastIndex(k, ".")+1]
		for name, output := range map[string]string{"username": "{{username}}", "user": "{{username}}", "password": "{{password}}"} {
			if _, ok := s.props[prefix+name]; ok {
				n.Env[s.variable(prefix+name)] = output
			}
		}
	}
}

// springInfra finds the infrastructure, by the properties and by the dependencies.
func (r *Report) springInfra(s *spring) {
	r.springDatabases(s)
	m := r.Manifest
	set := func(prefix string, names ...string) map[string]string {
		out := map[string]string{}
		for _, n := range names {
			property, output, _ := strings.Cut(n, "=")
			out[s.variable(prefix+property)] = "{{" + cmp.Or(output, property) + "}}"
		}
		return out
	}
	aws := func(service string) map[string]string {
		return map[string]string{"AWS_ENDPOINT_URL_" + service: "{{url}}", "AWS_REGION": "{{region}}", "AWS_ACCESS_KEY_ID": "{{accessKey}}", "AWS_SECRET_ACCESS_KEY": "{{secretKey}}"}
	}
	redis := "spring.data.redis."
	if slices.ContainsFunc(s.keys(), func(k string) bool { return strings.HasPrefix(k, "spring.redis.") }) {
		redis = "spring.redis."
	}
	jdbc := set("spring.datasource.", "url=jdbcUrl", "username", "password")
	for _, d := range []struct {
		infra string
		deps  []string
		env   map[string]string
	}{
		{"postgres", []string{"org.postgresql"}, jdbc},
		{"mysql", []string{"mysql-connector", "mariadb-java-client"}, jdbc},
		{"mongodb", []string{"starter-data-mongodb", "mongodb-driver"}, set("spring.data.mongodb.", "uri=url")},
		{"redis", []string{"data-redis", "jedis", "lettuce-core", "redisson"}, set(redis, "host", "port")},
		{"rabbitmq", []string{"starter-amqp", "binder-rabbit", "stream-rabbit"}, set("spring.rabbitmq.", "host", "port", "username", "password")},
		{"consul", []string{"starter-consul"}, set("spring.cloud.consul.", "host", "port")},
		{"s3", []string{"<artifactId>s3</artifactId>", "awssdk:s3", "aws-starter-s3"}, aws("S3")},
		{"sqs", []string{"<artifactId>sqs</artifactId>", "awssdk:sqs", "aws-starter-sqs"}, aws("SQS")},
	} {
		if _, known := m.Infra[d.infra]; !known && s.has(d.deps...) {
			maps.Copy(m.need(d.infra, "a dependency of the project").Env, d.env)
		}
	}
	if m.Infra["s3"] != nil {
		r.note("it uses S3: write its buckets in requires.infra.s3.buckets")
	}
	for _, broker := range []string{"rabbitmq", "sqs"} {
		if m.Infra[broker] != nil {
			r.note("it uses " + broker + ": only what it reads was looked for; write what it publishes in provides.events")
		}
	}
	if m.Infra["consul"] != nil {
		r.note("it uses Consul: if it finds other services there, write them in requires.services")
	}
	if s.has("r2dbc") {
		r.note("it uses R2DBC: give it SPRING_R2DBC_URL, as in r2dbc:postgresql://{{host}}:{{port}}/{{database}}")
	}
}

func (r *Report) springKafka(s *spring) {
	if !s.has("spring-kafka", "starter-kafka", "kafka-clients", "kafka-streams", "binder-kafka", "stream-kafka") {
		return
	}
	n := r.Manifest.need("kafka", "a dependency of the project")
	for _, k := range s.keys() {
		switch q := squash(k); {
		case strings.HasSuffix(q, "bootstrapservers") || strings.HasSuffix(q, "binderbrokers"):
			n.Env[s.variable(k)] = "{{bootstrapServers}}"
		case strings.HasSuffix(q, "schemaregistryurl") || strings.HasSuffix(q, "schemaregistryclientendpoint"):
			n.Env[s.variable(k)] = "{{schemaRegistryUrl}}"
		}
	}
	if len(n.Env) == 0 {
		n.Env["SPRING_KAFKA_BOOTSTRAP_SERVERS"] = "{{bootstrapServers}}"
	}
	if s.has("kafka-streams") {
		n.Env["SPRING_KAFKA_STREAMS_PROPERTIES_COMMIT_INTERVAL_MS"] = "200"
		r.note("it uses Kafka Streams, which commits every 30 s: the manifest has SPRING_KAFKA_STREAMS_PROPERTIES_COMMIT_INTERVAL_MS=200, so that the scenarios do not wait for it. " +
			"It works with @EnableKafkaStreams; without it, set commit.interval.ms in another way")
	}
}

// What the code says of topics and queues. A name is a text, a constant, or a field with a property.
var (
	listens   = regexp.MustCompile(`@(Kafka|Rabbit|Sqs)Listener\s*\(`)
	namesArg  = regexp.MustCompile(`(?s)\b(?:topics|queues|queueNames|value)\s*=\s*(\{(?:"[^"]*"|[^"}])*\}|\[(?:"[^"]*"|[^"\]])*\]|"[^"]*"|[^,)]+)`)
	word      = `("[^"]*"|[A-Za-z_][\w.]*)`
	sends     = regexp.MustCompile(`(?i)\b\w*(?:kafka|template|producer)\w*\s*\.\s*send\s*\(\s*(?:new\s+ProducerRecord\s*(?:<[^>]*>+)?\s*\(\s*)?` + word + `\s*,`)
	reads     = regexp.MustCompile(`\.\s*(?:<[^()]*>\s*)?(?:stream|table|globalTable)\s*\(\s*` + word + `\s*[,)]`)
	writes    = regexp.MustCompile(`\.\s*(?:<[^()]*>\s*)?to\s*\(\s*` + word + `\s*[,)]`)
	constants = regexp.MustCompile(`\b(?:String|val)\s+(\w+)\s*(?::\s*String\s*)?=\s*("[^"]*")`)
	injected  = regexp.MustCompile(`@Value\s*\(\s*("[^"]*")\s*\)\s*(?:(?:private|protected|final|lateinit|var|val)\s+)*(?:String\s+)?(\w+)`)
	eachWord  = regexp.MustCompile(word)
)

// springTopics reads the topics and the queues from the code. Of those that it cannot read, it says where they are.
func (r *Report) springTopics(all map[string]string, s *spring) {
	m := r.Manifest
	code := slices.DeleteFunc(slices.Sorted(maps.Keys(all)), func(f string) bool {
		return !strings.HasPrefix(f, "src/main/") || (path.Ext(f) != ".java" && path.Ext(f) != ".kt")
	})
	known := map[string]string{}
	for _, f := range code {
		for _, c := range constants.FindAllStringSubmatch(all[f], -1) {
			known[c[1]] = c[2]
		}
		for _, v := range injected.FindAllStringSubmatch(all[f], -1) {
			known[v[2]] = v[1]
		}
	}
	for _, f := range code {
		text := all[f]
		add := func(to *[]Topic, broker, name string, at int) {
			where := fmt.Sprintf("%s:%d", path.Base(f), 1+strings.Count(text[:at], "\n"))
			if !strings.HasPrefix(name, `"`) {
				name = known[name[strings.LastIndex(name, ".")+1:]]
			}
			name = s.resolve(strings.ReplaceAll(strings.Trim(name, `"`), `\$`, "$"))
			if name == "" || strings.ContainsAny(name, "#{} ") {
				r.note("a topic or a queue could not be read: " + where)
				return
			}
			for one := range strings.SplitSeq(name, ",") {
				if !slices.ContainsFunc(*to, func(o Topic) bool { return o.Name == one && o.Broker == broker }) {
					*to = append(*to, Topic{Broker: broker, Name: one, Where: where})
				}
			}
		}
		for _, at := range listens.FindAllStringSubmatchIndex(text, -1) {
			args := inside(text[at[1]:])
			broker := map[string]string{"Kafka": "", "Rabbit": "rabbitmq", "Sqs": "sqs"}[text[at[2]:at[3]]]
			names := args[:strings.IndexAny(args+",", ",")] // @SqsListener("orders")
			if arg := namesArg.FindStringSubmatch(args); arg != nil {
				names = arg[1]
			} else if !strings.HasPrefix(strings.TrimSpace(args), `"`) {
				names = "unknown"
			}
			for _, w := range eachWord.FindAllString(names, -1) {
				add(&m.Consumes, broker, w, at[0])
			}
		}
		if m.Infra["kafka"] == nil {
			continue
		}
		for _, at := range sends.FindAllStringSubmatchIndex(text, -1) {
			add(&m.Publishes, "", text[at[2]:at[3]], at[0])
		}
		if !strings.Contains(text, "kafka.streams") {
			continue
		}
		for _, at := range reads.FindAllStringSubmatchIndex(text, -1) {
			add(&m.Consumes, "", text[at[2]:at[3]], at[0])
		}
		for _, at := range writes.FindAllStringSubmatchIndex(text, -1) {
			add(&m.Publishes, "", text[at[2]:at[3]], at[0])
		}
	}
	if m.Infra["kafka"] != nil && len(m.Publishes)+len(m.Consumes) == 0 {
		r.note("it uses Kafka, but its topics were not found: write them in consumes and provides.events")
	}
}

// inside is the text until the parenthesis that closes.
func inside(text string) string {
	depth, quote := 0, false
	for i, c := range text {
		switch {
		case c == '"':
			quote = !quote
		case quote:
		case c == '(':
			depth++
		case c == ')' && depth == 0:
			return text[:i]
		case c == ')':
			depth--
		}
	}
	return text
}

// springCalls finds the addresses of other services in the properties.
func (r *Report) springCalls(s *spring, catalog []string) {
	m := r.Manifest
	for _, k := range s.keys() {
		v := s.plain(k)
		if !strings.HasPrefix(v, "http://") && !strings.HasPrefix(v, "https://") || strings.Contains(squash(k), "schemaregistry") {
			continue
		}
		if strings.HasPrefix(k, "spring.") || strings.HasPrefix(k, "management.") || strings.HasPrefix(k, "springdoc.") {
			r.note(k + " is the address " + v + ": see if something has to answer there")
			continue
		}
		env := map[string]string{s.variable(k): onService(v)}
		if name := who(catalog, m.Name, v, k); name != "" {
			m.calls(name, env)
			continue
		}
		if m.Open == nil {
			m.Open = map[string]string{}
		}
		maps.Copy(m.Open, env)
	}
}
