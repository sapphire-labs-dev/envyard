package scaffold

import (
	"net/url"
	"slices"
	"strings"
)

// Report is a manifest that was written, and what somebody has to look at in it.
type Report struct {
	Manifest *Manifest
	Notes    []string
}

func (r *Report) note(text string) {
	if !slices.Contains(r.Notes, text) {
		r.Notes = append(r.Notes, text)
	}
}

// squash leaves a name without what people write in different ways: "order-created" and "OrderCreated".
func squash(s string) string { return notInName.ReplaceAllString(strings.ToLower(s), "") }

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
