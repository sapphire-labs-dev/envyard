// Package server serves the UI and the API of Envyard to several teams, which share one cluster: each team has a
// workspace, a queue of runs and a namespace.
package server

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/render"
)

// Config is the file of a server.
type Config struct {
	Cluster string `yaml:"cluster"` // the kind cluster of all the teams; only this server uses it
	Listen  string `yaml:"listen"`  // host:port
	// URL is how people reach the server, when something in front of it has another address.
	URL string `yaml:"url"`
	TLS struct {
		Cert string `yaml:"cert"`
		Key  string `yaml:"key"`
	} `yaml:"tls"`
	// Plaintext allows other machines to connect without TLS: something in front of the server has it.
	Plaintext bool            `yaml:"plaintext"`
	Memory    string          `yaml:"memory"`  // for all the teams; default: what the cluster has
	Timeout   time.Duration   `yaml:"timeout"` // of a run; default 1h
	Keep      time.Duration   `yaml:"keep"`    // how long what somebody deployed with 'up' stays when others need room; default 2h
	Teams     map[string]Team `yaml:"teams"`
	Users     map[string]User `yaml:"users"`

	dir string // of the file: the paths are relative to it
}

// Team is who shares a queue and an environment.
type Team struct {
	Workspace string `yaml:"workspace"` // its envyard-workspace.yaml
	Pull      bool   `yaml:"pull"`      // git pull in its folder before each run
	Memory    string `yaml:"memory"`    // the most that its environment can have; default: no limit
	// Builds lets the team build services here, from their git refs. It runs their build on this machine.
	Builds bool `yaml:"builds"`
	// Secrets is the file with the {{secret.NAME}} of the team, as NAME=value lines. Nothing else of this machine is read.
	Secrets string `yaml:"secrets"`
	// EntryPort is where the entrypoint of what the team has deployed answers, without a login.
	EntryPort int `yaml:"entryPort"`
}

// User is somebody who can log in, or a CI.
type User struct {
	Token string   `yaml:"token"` // "sha256:...", as 'envyard server token' prints it
	Teams []string `yaml:"teams"` // "*": all of them
}

func (u User) in(team string) bool {
	return slices.Contains(u.Teams, team) || slices.Contains(u.Teams, "*")
}

var (
	teamName  = regexp.MustCompile(`^[a-z]([a-z0-9-]{0,28}[a-z0-9])?$`)
	tokenHash = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
)

// Load reads and checks the file of a server.
func Load(file string) (*Config, error) {
	b, err := os.ReadFile(file)
	if err != nil {
		return nil, model.Errorf("cannot read the configuration of the server: %v", err)
	}
	c := &Config{Cluster: "envyard-server", Listen: "127.0.0.1:7070", Timeout: time.Hour, Keep: 2 * time.Hour}
	d := yaml.NewDecoder(bytes.NewReader(b))
	d.KnownFields(true)
	if err := d.Decode(c); err != nil {
		return nil, model.Errorf("%s: %v", file, err)
	}
	abs, err := filepath.Abs(file)
	if err != nil {
		return nil, err
	}
	c.dir = filepath.Dir(abs)
	if problems := c.check(); len(problems) > 0 {
		return nil, model.Errorf("%s:\n  %s", file, strings.Join(problems, "\n  "))
	}
	return c, nil
}

func (c *Config) path(p string) string {
	if filepath.IsAbs(p) {
		return p
	}
	return filepath.Join(c.dir, filepath.FromSlash(p))
}

func (c *Config) check() []string {
	var out []string
	errf := func(format string, a ...any) { out = append(out, fmt.Sprintf(format, a...)) }
	host, _, err := net.SplitHostPort(c.Listen)
	if err != nil {
		errf("listen: '%s' is not host:port", c.Listen)
	}
	if (c.TLS.Cert == "") != (c.TLS.Key == "") {
		errf("tls: it needs both cert and key")
	}
	if ip := net.ParseIP(host); err == nil && host != "localhost" && (ip == nil || !ip.IsLoopback()) && c.TLS.Cert == "" && !c.Plaintext {
		errf("listen: other machines can connect to '%s', and the tokens would go in the clear: set tls (cert and key), "+
			"or plaintext: true if something in front of the server has it", c.Listen)
	}
	if c.URL != "" {
		if u, err := url.Parse(c.URL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || strings.Trim(u.Path, "/") != "" {
			errf("url: '%s' is not like https://envyard.acme.com", c.URL)
		}
	}
	amount := func(where, text string) {
		if n, ok := render.Bytes(text); text != "" && (!ok || n == 0) {
			errf("%s: invalid memory '%s' (as in 8Gi)", where, text)
		}
	}
	amount("memory", c.Memory)
	if len(c.Teams) == 0 {
		errf("teams: there is none")
	}
	if len(c.Users) == 0 {
		errf("users: there is none; 'envyard server token <name>' makes one")
	}
	folders, ports := map[string]string{}, map[int]string{}
	for _, name := range model.SortedKeys(c.Teams) {
		t := c.Teams[name]
		if !teamName.MatchString(name) {
			errf("teams.%s: invalid name (up to 30 lowercase letters, digits and '-', starting with a letter)", name)
		}
		amount("teams."+name+".memory", t.Memory)
		if t.Workspace == "" {
			errf("teams.%s: workspace is required", name)
			continue
		}
		dir := filepath.Dir(c.path(t.Workspace))
		if other := folders[dir]; other != "" {
			errf("teams.%s: %s has the same workspace folder; each team needs a copy of its own", name, other)
		}
		folders[dir] = name
		if _, err := os.Stat(c.path(t.Workspace)); err != nil {
			errf("teams.%s: workspace file not found: %s", name, c.path(t.Workspace))
		}
		if t.Secrets != "" {
			if _, err := os.Stat(c.path(t.Secrets)); err != nil {
				errf("teams.%s: file of secrets not found: %s", name, c.path(t.Secrets))
			}
		}
		if p := t.EntryPort; p != 0 {
			if p < 0 || p > 65535 || ports[p] != "" {
				errf("teams.%s: entryPort %d is invalid, or of another team", name, p)
			}
			ports[p] = name
		}
	}
	tokens := map[string]string{}
	for _, name := range model.SortedKeys(c.Users) {
		u := c.Users[name]
		if !tokenHash.MatchString(u.Token) {
			errf("users.%s: token has to be the sha256:... that 'envyard server token %s' prints, not the token itself", name, name)
		} else if other := tokens[u.Token]; other != "" {
			errf("users.%s: %s has the same token", name, other)
		}
		tokens[u.Token] = name
		for _, t := range u.Teams {
			if _, ok := c.Teams[t]; !ok && t != "*" {
				errf("users.%s: there is no team '%s'", name, t)
			}
		}
	}
	return out
}

// NewToken makes the token of a user, and what the configuration has of it.
func NewToken() (token, hash string) {
	b := make([]byte, 32)
	_, _ = rand.Read(b) // it never fails
	token = "envyard_" + base64.RawURLEncoding.EncodeToString(b)
	return token, hashOf(token)
}

// hashOf does not need to be slow: a token is random, not something that a person chose.
func hashOf(token string) string {
	sum := sha256.Sum256([]byte(token))
	return "sha256:" + hex.EncodeToString(sum[:])
}
