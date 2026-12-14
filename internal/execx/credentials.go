package execx

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// dockerHub is how Docker and Kubernetes name the login of docker.io.
const dockerHub = "https://index.docker.io/v1/"

// Login is what 'docker login' saved for a registry. Never print it.
type Login struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

// String hides the login from messages.
func (Login) String() string { return "(hidden)" }

// GoString hides the login from messages.
func (Login) GoString() string { return "(hidden)" }

type dockerConfig struct {
	Auths map[string]struct {
		Auth          string `json:"auth"`
		IdentityToken string `json:"identitytoken"`
	} `json:"auths"`
	CredsStore  string            `json:"credsStore"`
	CredHelpers map[string]string `json:"credHelpers"`
}

// loginKey is the name of a registry host in Docker's configuration.
func loginKey(host string) string {
	if host == "docker.io" {
		return dockerHub
	}
	return host
}

// Logins finds the logins of this machine for some registry hosts, the way the docker command does: a helper
// for the host, the credentials store or the configuration file. Hosts without a login are left out.
func (Docker) Logins(hosts []string) (map[string]Login, error) {
	dir := os.Getenv("DOCKER_CONFIG")
	if dir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return nil, err
		}
		dir = filepath.Join(home, ".docker")
	}
	data, err := os.ReadFile(filepath.Join(dir, "config.json"))
	if errors.Is(err, os.ErrNotExist) {
		data, err = []byte("{}"), nil
	}
	if err != nil {
		return nil, err
	}
	var cfg dockerConfig
	if json.Unmarshal(data, &cfg) != nil {
		return nil, model.Errorf("cannot read %s: it is not valid JSON", filepath.Join(dir, "config.json"))
	}
	if cfg.CredsStore == "" && len(cfg.Auths) == 0 && len(cfg.CredHelpers) == 0 {
		cfg.CredsStore = defaultStore()
	}
	out := map[string]Login{}
	for _, h := range hosts {
		l, ok, err := cfg.login(h)
		if err != nil {
			return nil, err
		}
		if ok {
			out[h] = l
		}
	}
	return out, nil
}

// defaultStore is the one docker uses when its configuration says nothing about logins, or "" if it is not there.
func defaultStore() string {
	store := map[string]string{"windows": "wincred", "darwin": "osxkeychain"}[runtime.GOOS]
	if store == "" {
		store = "secretservice"
		if _, err := exec.LookPath("pass"); err == nil {
			store = "pass"
		}
	}
	if _, err := exec.LookPath("docker-credential-" + store); err != nil {
		return ""
	}
	return store
}

func (cfg dockerConfig) login(host string) (Login, bool, error) {
	key := loginKey(host)
	helper := cfg.CredHelpers[key]
	if helper == "" {
		helper = cfg.CredHelpers[host]
	}
	if helper == "" {
		helper = cfg.CredsStore
	}
	if helper != "" {
		l, ok, err := helperLogin(helper, key)
		if ok || err != nil {
			return withToken(host, l, ok, err)
		}
	}
	a, ok := cfg.Auths[key]
	if !ok {
		a, ok = cfg.Auths["https://"+host]
	}
	if !ok {
		return Login{}, false, nil
	}
	raw, err := base64.StdEncoding.DecodeString(a.Auth)
	user, password, found := strings.Cut(strings.TrimRight(string(raw), "\x00"), ":")
	if err != nil || (!found && a.IdentityToken == "") {
		return Login{}, false, nil // an empty entry: the login is in a store
	}
	if a.IdentityToken != "" {
		user, password = tokenUser, a.IdentityToken
	}
	return withToken(host, Login{user, password}, true, nil)
}

// tokenUser marks, in Docker's configuration, a password that is an identity token.
const tokenUser = "<token>"

// withToken turns an identity token into something Kubernetes can use: it only knows users and passwords. Azure
// takes its tokens as the password of a fixed user.
func withToken(host string, l Login, ok bool, err error) (Login, bool, error) {
	if !ok || err != nil || l.Username != tokenUser {
		return l, ok, err
	}
	if strings.HasSuffix(host, ".azurecr.io") {
		l.Username = "00000000-0000-0000-0000-000000000000"
		return l, true, nil
	}
	return Login{}, false, model.Errorf("the docker login of %s is an identity token, which Kubernetes cannot use: "+
		"log in again with a user and an access token (docker login %s -u <user>)", host, host)
}

// helperLogin asks a docker-credential-* program. Its output never goes to messages.
func helperLogin(helper, key string) (Login, bool, error) {
	program := "docker-credential-" + helper
	if _, err := exec.LookPath(program); err != nil {
		return Login{}, false, model.Errorf("docker keeps its logins with '%s', which is not in the PATH", program)
	}
	cmd := exec.Command(program, "get")
	cmd.Stdin = strings.NewReader(key)
	out, err := cmd.Output()
	if err != nil {
		return Login{}, false, nil // it has none for this host
	}
	var res struct{ Username, Secret string }
	if json.Unmarshal(out, &res) != nil || res.Secret == "" {
		return Login{}, false, nil
	}
	return Login{res.Username, res.Secret}, true, nil
}

// PullConfig is the content of a Kubernetes image pull secret (.dockerconfigjson) with some logins.
func PullConfig(logins map[string]Login) []byte {
	auths := map[string]any{}
	for host, l := range logins {
		auths[loginKey(host)] = map[string]string{"username": l.Username, "password": l.Password,
			"auth": base64.StdEncoding.EncodeToString([]byte(l.Username + ":" + l.Password))}
	}
	b, _ := json.Marshal(map[string]any{"auths": auths})
	return b
}

// ImageStatus is what a registry says about an image.
type ImageStatus int

// Image statuses. ImageUnknown is when the registry could not be asked, e.g. offline.
const (
	ImageFound ImageStatus = iota
	ImageMissing
	ImageDenied
	ImageUnknown
)

// Ask looks for an image in its own registry, with the docker logins of this machine. It does not pull it.
// The text is the answer of the registry when the status is ImageUnknown.
func (Docker) Ask(ctx context.Context, image string) (ImageStatus, string) {
	out, ok := Capture(ctx, "docker", "buildx", "imagetools", "inspect", image)
	if !ok && strings.Contains(out, "is not a docker command") { // no buildx: a command that tells less
		out, ok = Capture(ctx, "docker", "manifest", "inspect", image)
	}
	if ok {
		return ImageFound, ""
	}
	return imageStatus(out), strings.TrimSpace(out)
}

func imageStatus(answer string) ImageStatus {
	a := strings.ToLower(answer)
	for _, s := range []string{"unauthorized", "denied", "authentication required", "no basic auth", "forbidden"} {
		if strings.Contains(a, s) {
			return ImageDenied
		}
	}
	for _, s := range []string{"no such manifest", "manifest unknown", "not found", "name unknown"} {
		if strings.Contains(a, s) {
			return ImageMissing
		}
	}
	return ImageUnknown
}
