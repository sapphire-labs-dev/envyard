package load_test

import (
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/load"
)

// gitWorkspace turns the acme example into one git repo per service (in a temp folder) and a workspace
// that points at them with file:// URLs. payments gets a branch feature-x that renames amount -> total.
func gitWorkspace(t *testing.T) (wsFile, repos string) {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not installed")
	}
	root := t.TempDir()
	repos = filepath.Join(root, "repos")
	acme := filepath.Join("..", "..", "examples", "acme")
	var lines []string
	for _, svc := range []string{"gateway", "inventory", "notifications", "orders", "payments"} {
		dir := filepath.Join(repos, svc)
		copyDir(t, filepath.Join(acme, "services", svc), dir)
		run(t, dir, "init", "-q", "-b", "main")
		run(t, dir, "add", "-A")
		run(t, dir, "commit", "-q", "-m", "initial")
		lines = append(lines, "  "+svc+": { repo: \"file:///"+filepath.ToSlash(dir)+"\" }")
	}
	pay := filepath.Join(repos, "payments")
	run(t, pay, "checkout", "-q", "-b", "feature-x")
	spec := filepath.Join(pay, "api", "openapi.yaml")
	b, _ := os.ReadFile(spec)
	s := strings.ReplaceAll(string(b), "required: [orderRef, amount]", "required: [orderRef, total]")
	s = strings.ReplaceAll(s, "amount: { type: number }", "total: { type: number }")
	if s == string(b) {
		t.Fatal("payments openapi changed; update the test")
	}
	os.WriteFile(spec, []byte(s), 0o644)
	run(t, pay, "commit", "-q", "-am", "rename amount to total")
	run(t, pay, "checkout", "-q", "main")

	ws := filepath.Join(root, "ws")
	copyDir(t, filepath.Join(acme, "flows"), filepath.Join(ws, "flows"))
	yaml := "apiVersion: envyard.io/v1alpha1\nkind: Workspace\nname: acme-git\nservices:\n" + strings.Join(lines, "\n") + "\n"
	wsFile = filepath.Join(ws, "envyard-workspace.yaml")
	if err := os.WriteFile(wsFile, []byte(yaml), 0o644); err != nil {
		t.Fatal(err)
	}
	return wsFile, repos
}

func run(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-c", "user.name=t", "-c", "user.email=t@t", "-c", "core.autocrlf=false"}, args...)...)
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
}

func copyDir(t *testing.T, from, to string) {
	t.Helper()
	err := filepath.WalkDir(from, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(from, p)
		if d.IsDir() {
			if d.Name() == "target" {
				return filepath.SkipDir
			}
			return os.MkdirAll(filepath.Join(to, rel), 0o755)
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(to, rel), b, 0o644)
	})
	if err != nil {
		t.Fatal(err)
	}
}

// check runs `envyard check` logic on the workspace's flows.
func check(t *testing.T, wsFile string, opt load.Options) []string {
	t.Helper()
	lw, err := load.WorkspaceWith(t.Context(), wsFile, opt)
	if err != nil {
		t.Fatal(err)
	}
	if r := load.Validate(lw); !r.OK() {
		t.Fatalf("invalid workspace: %v", r.Errors)
	}
	cat, err := flowyard.Load(lw, []string{lw.Root()}, func(s string) string { return s })
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, d := range cat.Diagnostics {
		if !d.Warning {
			out = append(out, d.String())
		}
	}
	return out
}

func TestGitCatalog(t *testing.T) {
	wsFile, _ := gitWorkspace(t)

	lw, err := load.WorkspaceWith(t.Context(), wsFile, load.Options{})
	if err != nil {
		t.Fatal(err)
	}
	pay := lw.Services["payments"]
	if pay.FromPath || !strings.Contains(pay.Source, "git file:///") || !strings.Contains(pay.Source, "@ default branch") {
		t.Errorf("source = %q", pay.Source)
	}
	if !strings.Contains(filepath.ToSlash(pay.Dir), ".envyard/repos/payments") {
		t.Errorf("dir = %s", pay.Dir)
	}
	if errs := check(t, wsFile, load.Options{}); len(errs) > 0 {
		t.Fatalf("main must be clean: %v", errs)
	}

	// the payments team renamed a field on a branch: the checkout scenario breaks, before any deploy
	errs := check(t, wsFile, load.Options{Refs: map[string]string{"payments": "feature-x"}})
	joined := strings.Join(errs, "\n")
	if !strings.Contains(joined, "unknown field 'amount'") {
		t.Fatalf("--ref payments=feature-x should break checkout:\n%s", joined)
	}
	lw, _ = load.WorkspaceWith(t.Context(), wsFile, load.Options{Refs: map[string]string{"payments": "feature-x"}})
	if !strings.Contains(lw.Services["payments"].Source, "@ feature-x") {
		t.Errorf("source = %q", lw.Services["payments"].Source)
	}
}

// The UI reads the workspace while a run builds another ref of the same service.
func TestARefDoesNotChangeTheFilesOfAnother(t *testing.T) {
	wsFile, _ := gitWorkspace(t)
	feature, err := load.WorkspaceWith(t.Context(), wsFile, load.Options{Refs: map[string]string{"payments": "feature-x"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := load.Workspace(wsFile); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(feature.Services["payments"].Dir, "api", "openapi.yaml"))
	if err != nil || !strings.Contains(string(b), "required: [orderRef, total]") {
		t.Errorf("the files are no longer those of feature-x: %v", err)
	}
}

func TestGitCatalogErrors(t *testing.T) {
	wsFile, repos := gitWorkspace(t)
	_, err := load.WorkspaceWith(t.Context(), wsFile, load.Options{Refs: map[string]string{"payments": "nope"}})
	if err == nil || !strings.Contains(err.Error(), "unknown ref 'nope'") || !strings.Contains(err.Error(), "feature-x") {
		t.Errorf("unknown ref: %v", err)
	}
	_, err = load.WorkspaceWith(t.Context(), wsFile, load.Options{Refs: map[string]string{"billing": "x"}})
	if err == nil || !strings.Contains(err.Error(), "not in the workspace catalog") {
		t.Errorf("unknown service: %v", err)
	}

	// a working copy wins over the repo (e.g. uncommitted changes)
	lw, err := load.WorkspaceWith(t.Context(), wsFile, load.Options{Paths: map[string]string{"orders": filepath.Join(repos, "orders")}})
	if err != nil {
		t.Fatal(err)
	}
	if o := lw.Services["orders"]; !strings.HasPrefix(o.Source, "local ") || o.Dir != filepath.Join(repos, "orders") {
		t.Errorf("orders: %s %s", o.Source, o.Dir)
	}
}

func TestRefOnPathService(t *testing.T) {
	_, err := load.WorkspaceWith(t.Context(), filepath.Join("..", "..", "examples", "acme", "envyard-workspace.yaml"),
		load.Options{Refs: map[string]string{"payments": "feature-x"}})
	if err == nil || !strings.Contains(err.Error(), "not a git repo") {
		t.Errorf("err = %v", err)
	}
}

// Who can push a branch must not read the files of the machine that runs it.
func TestAServiceDoesNotLeaveItsRepository(t *testing.T) {
	ws, repos := gitWorkspace(t)
	outside := filepath.Join(filepath.Dir(repos), "private.txt")
	if err := os.WriteFile(outside, []byte("private"), 0o600); err != nil {
		t.Fatal(err)
	}
	pay := filepath.Join(repos, "payments")
	run(t, pay, "checkout", "-q", "-b", "leaves")
	manifest := filepath.Join(pay, "envyard.yaml")
	b, _ := os.ReadFile(manifest)
	f, _ := filepath.Rel(filepath.Join(filepath.Dir(ws), ".envyard", "repos", "x"), outside)
	b = append(b, "\nfiles:\n  /in: "+filepath.ToSlash(f)+"\n"...)
	if err := os.WriteFile(manifest, b, 0o644); err != nil {
		t.Fatal(err)
	}
	run(t, pay, "commit", "-q", "-am", "reads a file of somebody else")
	lw, err := load.WorkspaceWith(t.Context(), ws, load.Options{Refs: map[string]string{"payments": "leaves"}})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(lw.Services["payments"].Resolve(filepath.ToSlash(f))); err == nil {
		t.Errorf("read %q", got)
	}
	if v := load.Validate(lw); v.OK() || !strings.Contains(strings.Join(v.Errors, "\n"), "file not found") {
		t.Error(v.Errors)
	}
}

func TestLinksAreFilesWhenAsked(t *testing.T) {
	ws, repos := gitWorkspace(t)
	pay := filepath.Join(repos, "payments")
	link := filepath.Join(pay, "link.txt")
	if err := os.WriteFile(link, []byte("../../private.txt"), 0o644); err != nil {
		t.Fatal(err)
	}
	hash, err := exec.Command("git", "-C", pay, "hash-object", "-w", "link.txt").Output()
	if err != nil {
		t.Fatal(err)
	}
	run(t, pay, "update-index", "--add", "--cacheinfo", "120000,"+strings.TrimSpace(string(hash))+",link.txt")
	run(t, pay, "commit", "-q", "-m", "a link")
	lw, err := load.WorkspaceWith(t.Context(), ws, load.Options{NoLinks: true})
	if err != nil {
		t.Fatal(err)
	}
	if st, err := os.Lstat(lw.Services["payments"].Resolve("link.txt")); err != nil || !st.Mode().IsRegular() {
		t.Error(st, err)
	}
}
