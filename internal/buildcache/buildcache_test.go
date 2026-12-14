package buildcache

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

func write(t *testing.T, file, text string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
}

func service(dir, kind string) *model.LoadedService {
	return &model.LoadedService{Name: "a", Dir: dir, Manifest: &model.Service{Image: &model.Image{Build: &model.Build{Type: kind}}}}
}

func TestSourceFollowsTheCode(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "a")
	write(t, filepath.Join(root, "pom.xml"), "<project><version>1-SNAPSHOT</version><modules><module>a</module></modules></project>")
	write(t, filepath.Join(dir, "pom.xml"), "<project><parent><version>1-SNAPSHOT</version></parent></project>")
	write(t, filepath.Join(dir, "src", "A.java"), "class A {}")
	s := service(dir, "jib")
	last := Source(s)
	if last == "" || Source(s) != last {
		t.Fatal("the same code has the same source")
	}
	write(t, filepath.Join(dir, "target", "A.class"), "x")
	if Source(s) != last {
		t.Error("what the build writes is not its source")
	}
	for name, change := range map[string]func(){
		"a file changed":     func() { write(t, filepath.Join(dir, "src", "A.java"), "class B {}") },
		"a file was added":   func() { write(t, filepath.Join(dir, "src", "target", "C.java"), "class C {}") },
		"a file was renamed": func() { _ = os.Rename(filepath.Join(dir, "src", "A.java"), filepath.Join(dir, "src", "B.java")) },
		"the parent changed": func() { write(t, filepath.Join(root, "pom.xml"), "<project><version>2</version></project>") },
		"another JDK":        func() { t.Setenv("JAVA_HOME", "elsewhere") },
	} {
		change()
		if now := Source(s); now == last || now == "" {
			t.Errorf("%s, and the source is %q", name, now)
		} else {
			last = now
		}
	}
	for _, kind := range []string{"dockerfile", "command"} {
		if Source(service(dir, kind)) != "" {
			t.Errorf("nobody knows what a %s reads", kind)
		}
	}
}

// What these depend on changes without any change in the folder.
func TestSourceInDoubt(t *testing.T) {
	for name, pom := range map[string]string{
		"a snapshot":             "<project><version>1</version><dependencies><dependency><version>2-SNAPSHOT</version></dependency></dependencies></project>",
		"a property":             "<project><version>1-SNAPSHOT</version><properties><lib.version>2-SNAPSHOT</lib.version></properties></project>",
		"another module":         "<project><version>1-SNAPSHOT</version><dependencies><dependency><version>${project.version}</version></dependency></dependencies></project>",
		"latest":                 "<project><version>1</version><dependencies><dependency><version>LATEST</version></dependency></dependencies></project>",
		"a range":                "<project><version>1</version><dependencies><dependency><version>[1.0,2.0)</version></dependency></dependencies></project>",
		"a snapshot parent":      "<project><parent><version>1-SNAPSHOT</version><relativePath/></parent></project>",
		"modules":                "<project><version>1</version><modules><module>x</module></modules></project>",
		"a file that is no pom":  "<project",
		"a parent far from here": "<project><parent><version>1-SNAPSHOT</version><relativePath>../../no/pom.xml</relativePath></parent></project>",
	} {
		dir := filepath.Join(t.TempDir(), "a")
		write(t, filepath.Join(dir, "pom.xml"), pom)
		if Source(service(dir, "jib")) != "" {
			t.Errorf("%s: it may have changed", name)
		}
	}
	dir := t.TempDir()
	write(t, filepath.Join(dir, "pom.xml"), "<project><parent><version>3.3.5</version><relativePath/></parent><version>1-SNAPSHOT</version></project>")
	if Source(service(dir, "jib")) == "" {
		t.Error("a released parent does not change")
	}
}

func TestCache(t *testing.T) {
	file := filepath.Join(t.TempDir(), "builds.json")
	if err := Open(file).Built("a:1", "s", "id"); err != nil {
		t.Fatal(err)
	}
	c := Open(file)
	for _, x := range []struct {
		image, source, id string
		want              bool
	}{{"a:1", "s", "id", true}, {"a:1", "other", "id", false}, {"a:1", "s", "other", false}, {"b:1", "s", "id", false}, {"b:1", "", "", false}} {
		if got := c.Same(x.image, x.source, x.id); got != x.want {
			t.Errorf("%+v: %v", x, got)
		}
	}
	_ = c.Built("a:1", "", "id") // it cannot be told any more
	if Open(file).Same("a:1", "s", "id") {
		t.Error("it forgot nothing")
	}
	write(t, file, "null")
	if err := Open(file).Built("a:1", "s", "id"); err != nil {
		t.Error(err)
	}
}
