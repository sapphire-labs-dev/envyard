package runtime

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

func TestConsulRegistrationsPointAtTheProxy(t *testing.T) {
	pods := []pod{{ip: "10.0.0.5", name: "devices-abc", service: "devices"}, {ip: "10.0.0.9", name: "kafka-1", service: "kafka"}}
	services := []ConsulService{{Service: "devices", Port: 8080, Name: "devices-api"}}
	for _, c := range []struct {
		what, body string
		catalog    bool
		caller     string
		want, name string // want "": the same body
	}{
		{"its own address", `{"Name":"devices-api","Address":"10.0.0.5","Port":8080,"Tags":["a"]}`, false, "10.0.0.5",
			`{"Address":"devices","Name":"devices-api","Port":8080,"Tags":["a"]}`, "devices-api"},
		{"no address: who calls", `{"name":"x","port":8080}`, false, "10.0.0.5", `{"Address":"devices","name":"x","port":8080}`, "x"},
		{"the name of its pod", `{"Name":"x","Address":"devices-abc","Port":8080}`, false, "", `{"Address":"devices","Name":"x","Port":8080}`, "x"},
		{"other addresses go away", `{"Name":"x","Address":"10.0.0.5","Port":8080,"TaggedAddresses":{"lan":{"Address":"10.0.0.5","Port":8080}}}`,
			false, "", `{"Address":"devices","Name":"x","Port":8080}`, "x"},
		{"the port for its management", `{"Name":"x-management","Address":"10.0.0.5","Port":9090}`, false, "10.0.0.5", "", ""},
		{"something outside", `{"Name":"x","Address":"example.com","Port":443}`, false, "10.0.0.5", "", ""},
		{"not a service of the workspace", `{"Name":"x","Address":"10.0.0.9","Port":9092}`, false, "10.0.0.9", "", ""},
		{"not JSON", `{`, false, "10.0.0.5", "", ""},
		{"the catalog", `{"Node":"n","Address":"10.0.0.5","Service":{"Service":"x","Port":8080}}`, true, "",
			`{"Address":"10.0.0.5","Node":"n","Service":{"Address":"devices","Port":8080,"Service":"x"}}`, "x"},
		{"a node", `{"Node":"n","Address":"10.0.0.5"}`, true, "", "", ""},
	} {
		got, name := consulThroughProxy([]byte(c.body), c.catalog, c.caller, pods, services)
		if c.want == "" {
			c.want = c.body
		}
		if string(got) != c.want || name != c.name {
			t.Errorf("%s:\n  got  %s %q\n  want %s %q", c.what, got, name, c.want, c.name)
		}
	}
}

// fakeConsul answers the parts of the API that the agent uses, and remembers what it was asked.
func fakeConsul(t *testing.T, kv string) (*Agent, *[]string) {
	var asked []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if r.Method == http.MethodGet {
			if kv == "" {
				w.WriteHeader(http.StatusNotFound)
			}
			_, _ = io.WriteString(w, kv)
			return
		}
		asked = append(asked, strings.TrimSpace(r.Method+" "+r.URL.EscapedPath()+" "+string(b)))
	}))
	t.Cleanup(srv.Close)
	a := NewAgent("envyard", nil)
	a.Consul = srv.URL
	a.ConsulServices = []ConsulService{{Service: "devices", Port: 8080, Name: "devices"}}
	a.listPods = func(context.Context) ([]pod, error) { return []pod{{ip: "127.0.0.1", service: "devices"}}, nil }
	return a, &asked
}

func TestConsulStartsWithTheKeysAndTheServices(t *testing.T) {
	a, asked := fakeConsul(t, "")
	body, _ := json.Marshal(ConsulRequest{KV: map[string][]byte{"config/a b": []byte("1")}})
	w := httptest.NewRecorder()
	a.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/consul", strings.NewReader(string(body))))
	want := []string{"PUT /v1/kv/config/a%20b 1",
		`PUT /v1/agent/service/register {"Address":"devices","ID":"envyard-devices","Name":"devices","Port":8080}`}
	if w.Code != http.StatusNoContent || !slices.Equal(*asked, want) {
		t.Errorf("%d %s\n got %q\nwant %q", w.Code, w.Body, *asked, want)
	}
}

func TestConsulReset(t *testing.T) {
	a, asked := fakeConsul(t, `[{"Key":"same","Value":"MQ=="},{"Key":"changed","Value":"OQ=="},{"Key":"new","Value":null},
		{"Key":"lock","Value":null,"Session":"s-1"}]`)
	err := a.consulReset(context.Background(), map[string][]byte{"same": []byte("1"), "changed": []byte("1"), "gone": []byte("1")})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(*asked)
	if want := []string{"DELETE /v1/kv/new", "PUT /v1/kv/changed 1", "PUT /v1/kv/gone 1"}; !slices.Equal(*asked, want) {
		t.Errorf("got %q, want %q", *asked, want)
	}
}

func TestServicesRegisterThroughTheAgent(t *testing.T) {
	a, asked := fakeConsul(t, "")
	h, err := a.ConsulHandler()
	if err != nil {
		t.Fatal(err)
	}
	front := httptest.NewServer(h)
	defer front.Close()
	req, _ := http.NewRequest(http.MethodPut, front.URL+"/v1/agent/service/register", strings.NewReader(`{"Name":"devices","Port":8080}`))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	want := []string{`PUT /v1/agent/service/register {"Address":"devices","Name":"devices","Port":8080}`,
		"PUT /v1/agent/service/deregister/envyard-devices"} // the entry that Envyard had made
	if !slices.Equal(*asked, want) {
		t.Errorf("got %q, want %q", *asked, want)
	}
}

func TestParseKV(t *testing.T) {
	kv, err := ParseKV([]byte(`[{"key":"a/b","flags":0,"value":"MzA="},{"key":"empty","flags":0,"value":""}]`))
	if err != nil || string(kv["a/b"]) != "30" || len(kv) != 2 {
		t.Errorf("%v %v", kv, err)
	}
	for _, bad := range []string{`{}`, `[{"value":"MzA="}]`, `[{"key":"a","value":"not base64!"}]`} {
		if _, err := ParseKV([]byte(bad)); err == nil {
			t.Errorf("%s: no error", bad)
		}
	}
}

func TestMigrationTablesOfCrateStay(t *testing.T) {
	for table, want := range map[string]bool{`"a"."flyway_schema_history"`: true, `"a"."DATABASECHANGELOG"`: true, `"a"."orders"`: false} {
		if got := keepsMigrations(table); got != want {
			t.Errorf("%s: %v", table, got)
		}
	}
}
