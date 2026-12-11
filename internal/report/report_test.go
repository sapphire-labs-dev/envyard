package report

import (
	"encoding/xml"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/runner"
)

func sample() runner.Result {
	t0 := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	ok := runner.Case{Flow: "checkout", File: "flows/checkout.flowyard", Name: "approved order", Line: 10,
		Duration: 840 * time.Millisecond,
		Steps: []runner.StepResult{
			{Line: 11, Text: `When [HTTP] POST /checkout inputs [gateway] with { "sku": "SKU-1" }`, Role: "when", OK: true},
			{Line: 12, Text: `Then [gateway] [HTTP] POST /orders inputs [orders]`, Role: "then", OK: true},
		},
		Events: []runner.Event{
			{Time: t0, Kind: "http", From: "envyard", To: "gateway", Method: "POST", Path: "/checkout", Status: 200,
				Request: `{"sku":"SKU-1"}`, Response: `{"order":{"status":"CONFIRMED"}}`, Verdict: runner.Trigger, Lines: []int{11}},
			{Time: t0, Kind: "http", From: "gateway", To: "orders", Method: "POST", Path: "/orders", Status: 200,
				Verdict: runner.Verified, Lines: []int{12}},
			{Time: t0, Kind: "http", From: "orders", To: "payments", Method: "POST", Path: "/payments", Status: 201,
				Stubbed: true, Verdict: runner.Unverified},
			{Time: t0, Kind: "kafka", From: "payments", To: "(payment-processed)", Topic: "payment-processed",
				Request: `{"status":"APPROVED"}`, Verdict: runner.Forbidden, Lines: []int{13}},
		}}
	bad := runner.Case{Flow: "checkout", File: "flows/checkout.flowyard", Name: "<script>x</script>", Line: 20,
		Failures: []string{"line 22: no matching message"},
		Steps:    []runner.StepResult{{Line: 22, Text: "Then ...", Role: "then", OK: false, Msg: "no matching message"}}}
	return runner.Result{Passed: 1, Failed: 1, Cases: []runner.Case{ok, bad}}
}

func TestWrite(t *testing.T) {
	out := filepath.Join(t.TempDir(), "r", "report.html")
	meta := Meta{Workspace: "acme", Generated: time.Now(), Modes: map[string]map[string]string{
		"checkout": {"payments": "mock - WireMock"}}}
	if err := Write(out, sample(), meta); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	html := string(b)
	for _, want := range []string{
		"1/2 passed", "approved order", "mock - WireMock", `href="#s1-e2"`, `id="s1-e2"`,
		"(payment-processed)", `&#34;status&#34;: &#34;CONFIRMED&#34;`, "no matching message", "&lt;script&gt;",
		`class="ev forbidden"`, "→ 201 mock",
	} {
		if !strings.Contains(html, want) {
			t.Errorf("report missing %q", want)
		}
	}
	if strings.Contains(html, "<script>x</script>") {
		t.Error("scenario names must be escaped")
	}
	// the failed scenario is open, the passed one is not
	if !regexp.MustCompile(`id="s2"\s+open`).MatchString(html) || regexp.MustCompile(`id="s1"\s+open`).MatchString(html) {
		t.Error("only failed scenarios start expanded")
	}
	// every SVG is well-formed XML
	for _, svg := range regexp.MustCompile(`(?s)<svg.*?</svg>`).FindAllString(html, -1) {
		d := xml.NewDecoder(strings.NewReader(svg))
		for {
			if _, err := d.Token(); err != nil {
				if err.Error() != "EOF" {
					t.Fatalf("invalid SVG: %v", err)
				}
				break
			}
		}
	}
}
