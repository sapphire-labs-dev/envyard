package execx

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// TestMain also plays a credential helper: its copy in the PATH knows one host.
func TestMain(m *testing.M) {
	if strings.HasPrefix(filepath.Base(os.Args[0]), "docker-credential-") {
		var host string
		_, _ = fmt.Scanln(&host)
		switch host {
		case "helped.io":
			fmt.Println(`{"ServerURL":"helped.io","Username":"u","Secret":"from-helper"}`)
		case "acme.azurecr.io", "token.io":
			fmt.Println(`{"Username":"<token>","Secret":"t"}`)
		default:
			fmt.Println("credentials not found in native keychain")
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func useDockerConfig(t *testing.T, cfg string) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DOCKER_CONFIG", dir)
}

func installHelper(t *testing.T, name string) {
	t.Helper()
	self, err := os.ReadFile(os.Args[0])
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	program := filepath.Join(dir, "docker-credential-"+name)
	if Windows {
		program += ".exe"
	}
	if err := os.WriteFile(program, self, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	if _, err := exec.LookPath("docker-credential-" + name); err != nil {
		t.Fatal(err)
	}
}

func TestDockerLogins(t *testing.T) {
	installHelper(t, "fake")
	auth := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	useDockerConfig(t, fmt.Sprintf(`{"auths": {"ghcr.io": {"auth": %q}, "https://index.docker.io/v1/": {"auth": %q}, "helped.io": {}, "other.io": {"auth": %q}},
		"credHelpers": {"helped.io": "fake", "unknown.io": "fake"}}`, auth("me:a:b"), auth("hub:h"), auth("x:y")))
	got, err := (Docker{}).Logins([]string{"ghcr.io", "docker.io", "helped.io", "unknown.io", "nowhere.io"})
	want := map[string]Login{"ghcr.io": {"me", "a:b"}, "docker.io": {"hub", "h"}, "helped.io": {"u", "from-helper"}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("got %d logins, %v", len(got), err)
	}
	if s := fmt.Sprintf("%v %+v %#v %s", got, got, got, got["ghcr.io"]); strings.Contains(s, "a:b") || strings.Contains(s, "from-helper") {
		t.Error("a password can end up in a message")
	}

	useDockerConfig(t, `{"credsStore": "fake"}`)
	if got, err := (Docker{}).Logins([]string{"helped.io", "acme.azurecr.io", "nowhere.io"}); err != nil || len(got) != 2 ||
		got["acme.azurecr.io"] != (Login{"00000000-0000-0000-0000-000000000000", "t"}) {
		t.Errorf("store: %d logins, %v", len(got), err)
	}
	if _, err := (Docker{}).Logins([]string{"token.io"}); err == nil || !strings.Contains(err.Error(), "identity token") {
		t.Errorf("identity token: %v", err)
	}
	useDockerConfig(t, `{"credsStore": "not-installed"}`)
	if _, err := (Docker{}).Logins([]string{"x.io"}); err == nil || !strings.Contains(err.Error(), "docker-credential-not-installed") {
		t.Errorf("missing helper: %v", err)
	}
	if store := defaultStore(); store != "" { // without a configuration, docker uses the store of the system
		installHelper(t, store)
		t.Setenv("DOCKER_CONFIG", t.TempDir())
		if got, err := (Docker{}).Logins([]string{"helped.io"}); err != nil || len(got) != 1 {
			t.Errorf("default store: %d logins, %v", len(got), err)
		}
	}
	t.Setenv("DOCKER_CONFIG", t.TempDir())
	if got, err := (Docker{}).Logins([]string{"x.io"}); err != nil || len(got) != 0 {
		t.Errorf("no configuration: %d %v", len(got), err)
	}
}

func TestPullConfig(t *testing.T) {
	var got struct {
		Auths map[string]map[string]string `json:"auths"`
	}
	if err := json.Unmarshal(PullConfig(map[string]Login{"docker.io": {"u", "p"}, "ghcr.io": {"a", "b"}}), &got); err != nil {
		t.Fatal(err)
	}
	if hub := got.Auths["https://index.docker.io/v1/"]; hub["username"] != "u" || hub["password"] != "p" || hub["auth"] != "dTpw" || len(got.Auths) != 2 {
		t.Errorf("wrong docker.io entry (%d in total)", len(got.Auths))
	}
	if b := string(PullConfig(nil)); b != `{"auths":{}}` {
		t.Errorf("empty = %s", b)
	}
}

func TestImageStatus(t *testing.T) {
	for answer, want := range map[string]ImageStatus{
		"ERROR: docker.io/library/alpine:nope: not found":                                                                ImageMissing,
		"ERROR: failed to authorize: failed to fetch anonymous token: unexpected status from GET request: 403 Forbidden": ImageDenied,
		"ERROR: unexpected status from HEAD request to https://quay.io/v2/a/b/manifests/c: 401 Unauthorized":             ImageDenied,
		"unauthorized": ImageDenied,
		"errors:\ndenied: requested access to the resource is denied": ImageDenied,
		"no such manifest: docker.io/library/alpine:nope":             ImageMissing,
		"manifest unknown": ImageMissing,
		`Get "https://x.io/v2/": dial tcp: lookup x.io: no such host`:    ImageUnknown,
		`failed to configure transport: net/http: TLS handshake timeout`: ImageUnknown,
	} {
		if got := imageStatus(answer); got != want {
			t.Errorf("%q = %v, want %v", answer, got, want)
		}
	}
}

func TestPodmanLogins(t *testing.T) {
	home := t.TempDir()
	t.Setenv("DOCKER_CONFIG", filepath.Join(home, "docker"))
	t.Setenv("XDG_RUNTIME_DIR", filepath.Join(home, "run"))
	write := func(file, user string, hosts ...string) {
		auths := map[string]any{}
		for _, h := range hosts {
			auths[h] = map[string]string{"auth": base64.StdEncoding.EncodeToString([]byte(user + ":p"))}
		}
		b, _ := json.Marshal(map[string]any{"auths": auths})
		if err := errors.Join(os.MkdirAll(filepath.Dir(file), 0o755), os.WriteFile(file, b, 0o644)); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(home, "docker", "config.json"), "docker", "ghcr.io")
	write(filepath.Join(home, "run", "containers", "auth.json"), "podman", "ghcr.io", "docker.io")
	got, err := (Docker{}).Logins([]string{"ghcr.io", "docker.io", "quay.io"})
	if err != nil || len(got) != 2 || got["ghcr.io"].Username != "docker" || got["docker.io"].Username != "podman" {
		t.Errorf("got %d logins, %s, %s: %v", len(got), got["ghcr.io"].Username, got["docker.io"].Username, err)
	}
}
