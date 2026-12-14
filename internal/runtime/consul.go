package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

// ConsulPort is where the agent answers as Consul.
const ConsulPort = 8500

// maxRegistration is more than any registration of a service needs.
const maxRegistration = 1 << 20

// ConsulService is a service of the flow as others find it in Consul.
type ConsulService struct {
	Service string `json:"service"` // its host in the cluster, which is its proxy
	Port    int    `json:"port"`
	Name    string `json:"name"` // in Consul
}

func (s ConsulService) id() string { return "envyard-" + s.Service }

// ParseKV reads what "consul kv export" writes.
func ParseKV(b []byte) (map[string][]byte, error) {
	var entries []struct {
		Key   string `json:"key"`
		Value []byte `json:"value"`
	}
	if err := json.Unmarshal(b, &entries); err != nil {
		return nil, err
	}
	out := map[string][]byte{}
	for _, e := range entries {
		if e.Key == "" {
			return nil, fmt.Errorf("an entry has no key")
		}
		out[e.Key] = e.Value
	}
	return out, nil
}

// ConsulHandler stands in front of Consul and changes one thing: a service that registers itself does it with the
// address of its pod, and who found it there would call it without passing by its proxy, unseen. It is registered with
// the address of the proxy instead.
func (a *Agent) ConsulHandler() (http.Handler, error) {
	target, err := url.Parse(a.Consul)
	if err != nil {
		return nil, err
	}
	rp := httputil.NewSingleHostReverseProxy(target)
	rp.FlushInterval = -1 // watches and log streams answer little by little
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		catalog := r.URL.Path == "/v1/catalog/register"
		if r.Method != http.MethodPut || (!catalog && r.URL.Path != "/v1/agent/service/register") {
			rp.ServeHTTP(w, r)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxRegistration))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		ip, _, _ := net.SplitHostPort(r.RemoteAddr)
		pods, err := a.listPods(r.Context())
		if err != nil {
			log.Printf("consul: cannot tell who registers: %v", err)
		}
		changed, name := consulThroughProxy(body, catalog, ip, pods, a.ConsulServices)
		r.Body, r.ContentLength = io.NopCloser(bytes.NewReader(changed)), int64(len(changed))
		r.Header.Del("Content-Length")
		status := &statusWriter{ResponseWriter: w}
		rp.ServeHTTP(status, r)
		if status.code >= 300 {
			return
		}
		for _, s := range a.ConsulServices { // it is there twice: the entry of the service has its tags and its health
			if s.Name == name {
				if err := a.consulDo(r.Context(), http.MethodPut, "/v1/agent/service/deregister/"+s.id(), nil, nil); err != nil {
					log.Printf("consul: %v", err)
				}
			}
		}
	}), nil
}

type statusWriter struct {
	http.ResponseWriter
	code int
}

func (s *statusWriter) WriteHeader(code int)        { s.code = code; s.ResponseWriter.WriteHeader(code) }
func (s *statusWriter) Unwrap() http.ResponseWriter { return s.ResponseWriter }

// consulThroughProxy changes the address of a registration to the one of the proxy of the pod that it points to. It
// returns the name of the service in Consul too. What is not of a service of the flow stays as it was, with no name.
func consulThroughProxy(body []byte, catalog bool, callerIP string, pods []pod, services []ConsulService) ([]byte, string) {
	var reg map[string]any
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if dec.Decode(&reg) != nil {
		return body, "" // Consul says what is wrong
	}
	// Consul takes the names of the fields in any case
	field := func(m map[string]any, name string) (string, any) {
		for k, v := range m {
			if strings.EqualFold(k, name) {
				return k, v
			}
		}
		return name, nil
	}
	svc, nameField := reg, "Name"
	var outside string
	if catalog {
		_, v := field(reg, "Service")
		in, ok := v.(map[string]any)
		if !ok {
			return body, "" // a node or a check
		}
		svc, nameField = in, "Service"
		_, node := field(reg, "Address")
		outside, _ = node.(string)
	}
	addressKey, v := field(svc, "Address")
	address, _ := v.(string)
	if address == "" {
		address = outside
	}
	self := slices.Contains([]string{"", "localhost", "127.0.0.1", "::1", "0.0.0.0"}, address)
	i := slices.IndexFunc(pods, func(p pod) bool {
		return p.ip == address || p.name == address || (self && p.ip == callerIP)
	})
	if i < 0 {
		return body, ""
	}
	j := slices.IndexFunc(services, func(s ConsulService) bool { return s.Service == pods[i].service })
	if j < 0 {
		return body, ""
	}
	portKey, v := field(svc, "Port")
	port := fmt.Sprint(v)
	if v != nil && port != "0" && port != strconv.Itoa(services[j].Port) {
		return body, "" // another port of the pod, like the one for its management: there is no proxy for it
	}
	svc[addressKey], svc[portKey] = services[j].Service, services[j].Port
	if k, v := field(svc, "TaggedAddresses"); v != nil {
		delete(svc, k)
	}
	out, err := json.Marshal(reg)
	if err != nil {
		return body, ""
	}
	_, v = field(svc, nameField)
	name, _ := v.(string)
	return out, name
}

// handleConsul runs before the services do: it writes the keys and registers the services of the flow, also the mocks
// and those that expect somebody else to register them.
func (a *Agent) handleConsul(w http.ResponseWriter, r *http.Request) {
	var req ConsulRequest
	if err := decode(r, &req); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	err := a.consulReset(ctx, req.KV)
	for _, s := range a.ConsulServices {
		if err == nil {
			b, _ := json.Marshal(map[string]any{"ID": s.id(), "Name": s.Name, "Address": s.Service, "Port": s.Port})
			err = a.consulDo(ctx, http.MethodPut, "/v1/agent/service/register", b, nil)
		}
	}
	if err != nil {
		fail(w, http.StatusBadGateway, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// consulReset leaves only these keys, with these values. Keys that a session holds are locks of services that run (a
// leader, for example): they stay.
func (a *Agent) consulReset(ctx context.Context, want map[string][]byte) error {
	var have []struct {
		Key     string
		Value   []byte
		Session string
	}
	if err := a.consulDo(ctx, http.MethodGet, "/v1/kv/?recurse=true", nil, &have); err != nil {
		return err
	}
	same := map[string]bool{}
	for _, e := range have {
		v, wanted := want[e.Key]
		switch {
		case wanted:
			same[e.Key] = bytes.Equal(v, e.Value)
		case e.Session == "":
			if err := a.consulDo(ctx, http.MethodDelete, kvPath(e.Key), nil, nil); err != nil {
				return err
			}
		}
	}
	for k, v := range want {
		if same[k] {
			continue // who watches it would see a change
		}
		if err := a.consulDo(ctx, http.MethodPut, kvPath(k), v, nil); err != nil {
			return err
		}
	}
	return nil
}

func kvPath(key string) string {
	parts := strings.Split(key, "/")
	for i, p := range parts {
		parts[i] = url.PathEscape(p)
	}
	return "/v1/kv/" + strings.Join(parts, "/")
}

// consulDo calls Consul itself. Nothing there (404) leaves out as it is.
func (a *Agent) consulDo(ctx context.Context, method, path string, body []byte, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, a.Consul+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	resp, err := a.http.Do(req)
	if err != nil {
		return fmt.Errorf("consul: %w", err)
	}
	defer resp.Body.Close()
	if out != nil && resp.StatusCode == http.StatusNotFound {
		return nil
	}
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 1000))
		return fmt.Errorf("consul: %s %s: %s %s", method, path, resp.Status, strings.TrimSpace(string(b)))
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}
