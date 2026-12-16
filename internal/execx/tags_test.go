package execx

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

func TestTagsOfARegistry(t *testing.T) {
	t.Setenv("DOCKER_CONFIG", t.TempDir())
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path != "/v2/acme/orders/tags/list":
			w.WriteHeader(http.StatusNotFound)
		case r.URL.Query().Get("last") == "":
			w.Header().Set("Link", `</v2/acme/orders/tags/list?last=1.0>; rel="next"`)
			fmt.Fprint(w, `{"tags":["0.9","1.0"]}`)
		default:
			fmt.Fprint(w, `{"tags":["1.1"]}`)
		}
	}))
	defer srv.Close()
	host := strings.TrimPrefix(srv.URL, "http://")
	got, err := Docker{}.registryTags(context.Background(), host, "acme/orders")
	if err != nil || !slices.Equal(got, []string{"0.9", "1.0", "1.1"}) {
		t.Errorf("got %v, %v", got, err)
	}
	if _, err := (Docker{}).registryTags(context.Background(), host, "acme/other"); err == nil {
		t.Error("an image that is not there")
	}
}
