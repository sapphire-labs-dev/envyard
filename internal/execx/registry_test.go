package execx

import "testing"

func TestSplitImage(t *testing.T) {
	cases := []struct{ in, host, path, tag string }{
		{"ghcr.io/acme/orders:pr-42", "ghcr.io", "acme/orders", "pr-42"},
		{"localhost:5001/acme/orders:main", "localhost:5001", "acme/orders", "main"},
		{"acme/orders:1.0", "docker.io", "acme/orders", "1.0"},
		{"redis", "docker.io", "library/redis", "latest"},
		{"registry.example.com:8443/team/app", "registry.example.com:8443", "team/app", "latest"},
	}
	for _, c := range cases {
		h, p, tg := SplitImage(c.in)
		if h != c.host || p != c.path || tg != c.tag {
			t.Errorf("%s: got %s %s %s", c.in, h, p, tg)
		}
	}
	if got := LocalName("ghcr.io/acme/orders:pr-42"); got != "localhost:5001/acme/orders:pr-42" {
		t.Errorf("LocalName = %s", got)
	}
	if got := ImageHosts([]string{"ghcr.io/a:1", "ghcr.io/b:1", "x/y:1"}); len(got) != 2 || got[0] != "docker.io" || got[1] != "ghcr.io" {
		t.Errorf("ImageHosts = %v", got)
	}
}
