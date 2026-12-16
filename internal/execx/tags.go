package execx

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
)

// maxTags is how many tags of an image are worth showing.
const maxTags = 200

// Tags are the versions of an image, from its registry and from this machine. One of them may not answer: then there are
// those of the other, and why.
func (d Docker) Tags(ctx context.Context, image string) (tags []string, problem string) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if out, ok := Capture(ctx, "docker", "images", "--format", "{{.Tag}}", image); ok {
		for _, t := range strings.Fields(out) {
			if t != "<none>" && !slices.Contains(tags, t) {
				tags = append(tags, t)
			}
		}
	}
	host, path, _ := SplitImage(image)
	remote, err := d.registryTags(ctx, host, path)
	if err != nil {
		problem = fmt.Sprintf("%s: %v", host, err)
	}
	slices.Reverse(remote) // registries list them by name: the last ones are usually the newest
	for _, t := range remote {
		if !slices.Contains(tags, t) && len(tags) < maxTags {
			tags = append(tags, t)
		}
	}
	return tags, problem
}

// registryTags asks a registry, with the docker login of this machine if there is one.
func (d Docker) registryTags(ctx context.Context, host, path string) ([]string, error) {
	var login Login
	if logins, err := d.Logins([]string{host}); err == nil {
		login = logins[host]
	}
	if host == "docker.io" {
		host = "registry-1.docker.io"
	}
	scheme := "https"
	if strings.HasPrefix(host, "localhost:") || strings.HasPrefix(host, "127.0.0.1:") {
		scheme = "http"
	}
	set := func(r *http.Request) {
		if login.Password != "" {
			r.SetBasicAuth(login.Username, login.Password)
		}
	}
	var out []string
	next := "/v2/" + path + "/tags/list?n=1000"
	for range maxPages {
		resp, err := ask(ctx, scheme+"://"+host+next, set)
		if err == nil && resp.StatusCode == http.StatusUnauthorized {
			resp.Body.Close()
			var token string
			if token, err = tokenFor(ctx, resp.Header.Get("Www-Authenticate"), path, login); err != nil {
				return nil, err
			}
			set = func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+token) }
			resp, err = ask(ctx, scheme+"://"+host+next, set)
		}
		if err != nil {
			return nil, err
		}
		var page struct{ Tags []string }
		err = json.NewDecoder(io.LimitReader(resp.Body, 5<<20)).Decode(&page)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("it answered %d", resp.StatusCode)
		}
		if err != nil {
			return nil, err
		}
		out = append(out, page.Tags...)
		m := nextPage.FindStringSubmatch(resp.Header.Get("Link"))
		if m == nil {
			break
		}
		next = m[1]
	}
	return out, nil
}

// maxPages of tags are read; each one has those that the registry wants to give, often 100.
const maxPages = 20

// nextPage is where a registry says that the rest of a list is. Only its path is used: the login is for that host.
var nextPage = regexp.MustCompile(`<(?:https?://[^/>]+)?(/v2/[^>]+)>;\s*rel="?next`)

func ask(ctx context.Context, address string, set func(*http.Request)) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return nil, err
	}
	set(req)
	return http.DefaultClient.Do(req)
}

var challengeRe = regexp.MustCompile(`(\w+)="([^"]*)"`)

// tokenFor gets a token to read a repository, from where the registry says.
func tokenFor(ctx context.Context, challenge, path string, login Login) (string, error) {
	params := map[string]string{}
	for _, m := range challengeRe.FindAllStringSubmatch(challenge, -1) {
		params[m[1]] = m[2]
	}
	if !strings.HasPrefix(strings.ToLower(challenge), "bearer") || !strings.HasPrefix(params["realm"], "https://") {
		return "", fmt.Errorf("it asks for a login (docker login)")
	}
	q := url.Values{"service": {params["service"]}, "scope": {"repository:" + path + ":pull"}}
	resp, err := ask(ctx, params["realm"]+"?"+q.Encode(), func(r *http.Request) {
		if login.Password != "" {
			r.SetBasicAuth(login.Username, login.Password)
		}
	})
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var out struct {
		Token       string `json:"token"`
		AccessToken string `json:"access_token"`
	}
	if resp.StatusCode != http.StatusOK || json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&out) != nil {
		return "", fmt.Errorf("its login answered %d", resp.StatusCode)
	}
	if out.Token == "" {
		out.Token = out.AccessToken
	}
	return out.Token, nil
}
