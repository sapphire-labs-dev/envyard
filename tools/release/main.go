// Command release compiles the binaries that people download, for every system, from any of them:
//
//	go run ./tools/release -version 0.2.0
//
// Each one has the program that runs in the cluster inside, so it needs neither Go nor the sources. It writes the
// archives, one with the examples and their SHA256SUMS to dist/.
package main

import (
	"archive/zip"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
)

const (
	dist    = "dist"
	runtime = "internal/embedded/envyard-runtime.gz" // see internal/embedded
)

// targets by architecture: those of one share the program for the cluster.
var targets = []struct {
	arch    string
	systems []string
}{
	{"amd64", []string{"windows", "darwin", "linux"}},
	{"arm64", []string{"darwin", "linux"}},
}

func main() {
	log.SetFlags(0)
	version := flag.String("version", "", "version of the release, as in 0.2.0")
	flag.Parse()
	if !regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$`).MatchString(*version) {
		log.Fatal("give a version, as in: go run ./tools/release -version 0.2.0")
	}
	if err := release(*version); err != nil {
		log.Fatal("error: ", err)
	}
}

func release(version string) error {
	if _, err := os.Stat("cmd/envyard-runtime"); err != nil {
		return fmt.Errorf("run it from the root of the repository")
	}
	tmp, err := os.MkdirTemp("", "envyard-release-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	defer os.Remove(runtime)
	if err := os.RemoveAll(dist); err != nil {
		return err
	}
	if err := os.MkdirAll(dist, 0o755); err != nil {
		return err
	}
	license, err := os.ReadFile("LICENSE")
	if err != nil {
		return err
	}
	others, err := notices()
	if err != nil {
		return err
	}
	texts := []file{{"LICENSE", 0o644, license}, {"THIRD_PARTY_NOTICES.txt", 0o644, others}}
	var sums strings.Builder
	write := func(name string, archive []byte) error {
		fmt.Fprintf(&sums, "%x  %s\n", sha256.Sum256(archive), name)
		fmt.Printf("%-40s %.1f MB\n", name, float64(len(archive))/(1<<20))
		return os.WriteFile(filepath.Join(dist, name), archive, 0o644)
	}
	for _, t := range targets {
		program, err := build(tmp, "linux", t.arch, "./cmd/envyard-runtime", "-s -w")
		if err != nil {
			return err
		}
		if err := os.WriteFile(runtime, gzipped(program), 0o644); err != nil {
			return err
		}
		for _, system := range t.systems {
			cli, err := build(tmp, system, t.arch, "./cmd/envyard", "-s -w -X main.version="+version, "-tags", "release")
			if err != nil {
				return err
			}
			name, archive, err := pack(version, system, t.arch, cli, texts)
			if err != nil {
				return err
			}
			if err := write(name, archive); err != nil {
				return err
			}
		}
	}
	archive, err := examples(license)
	if err != nil {
		return err
	}
	if err := write("envyard-examples-"+version+".zip", archive); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dist, "SHA256SUMS"), []byte(sums.String()), 0o644)
}

func build(tmp, system, arch, pkg, ldflags string, more ...string) ([]byte, error) {
	out := filepath.Join(tmp, "out")
	args := append([]string{"build", "-trimpath", "-ldflags", ldflags, "-o", out}, more...)
	cmd := exec.Command("go", append(args, pkg)...)
	cmd.Env = append(os.Environ(), "GOOS="+system, "GOARCH="+arch, "CGO_ENABLED=0")
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("%s for %s/%s: %w", pkg, system, arch, err)
	}
	return os.ReadFile(out)
}

func gzipped(b []byte) []byte {
	var out bytes.Buffer
	w, _ := gzip.NewWriterLevel(&out, gzip.BestCompression)
	_, _ = w.Write(b) // to memory: it does not fail
	_ = w.Close()
	return out.Bytes()
}

// file is one of an archive.
type file struct {
	name string
	mode fs.FileMode
	data []byte
}

// pack makes the archive of a system.
func pack(version, system, arch string, cli []byte, texts []file) (name string, archive []byte, err error) {
	program := "envyard"
	if system == "windows" {
		program += ".exe"
	}
	archive, err = zipped(append([]file{{program, 0o755, cli}}, texts...))
	return fmt.Sprintf("envyard-%s-%s-%s.zip", version, system, arch), archive, err
}

// zipped keeps the permissions of the files: what unzip and macOS take out can be run.
func zipped(files []file) ([]byte, error) {
	var out bytes.Buffer
	w := zip.NewWriter(&out)
	for _, f := range files {
		h := &zip.FileHeader{Name: f.name, Method: zip.Deflate}
		h.SetMode(f.mode)
		to, err := w.CreateHeader(h)
		if err != nil {
			return nil, err
		}
		if _, err := to.Write(f.data); err != nil {
			return nil, err
		}
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

// examples packs those of the repository: only what git knows, as their folders also have builds and past runs.
func examples(license []byte) ([]byte, error) {
	list, err := exec.Command("git", "ls-files", "-z", "examples").Output()
	if err != nil {
		return nil, fmt.Errorf("git ls-files: %w", err)
	}
	files := []file{{"envyard-examples/LICENSE", 0o644, license}}
	for path := range strings.SplitSeq(strings.TrimRight(string(list), "\x00"), "\x00") {
		b, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		files = append(files, file{"envyard-" + path, 0o644, b})
	}
	return zipped(files)
}
