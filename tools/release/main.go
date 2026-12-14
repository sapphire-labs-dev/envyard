// Command release compiles the binaries that people download, for every system, from any of them:
//
//	go run ./tools/release -version 0.2.0
//
// Each one has the program that runs in the cluster inside, so it needs neither Go nor the sources. It writes the
// archives and their SHA256SUMS to dist/.
package main

import (
	"archive/tar"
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
	var sums strings.Builder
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
			name, archive, err := pack(version, system, t.arch, cli, license)
			if err != nil {
				return err
			}
			if err := os.WriteFile(filepath.Join(dist, name), archive, 0o644); err != nil {
				return err
			}
			fmt.Fprintf(&sums, "%x  %s\n", sha256.Sum256(archive), name)
			fmt.Printf("%-40s %d MB\n", name, len(archive)>>20)
		}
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

// pack makes a .zip for Windows and a .tar.gz, which keeps the permission to run, for the others.
func pack(version, system, arch string, cli, license []byte) (name string, archive []byte, err error) {
	name = fmt.Sprintf("envyard-%s-%s-%s", version, system, arch)
	var out bytes.Buffer
	if system == "windows" {
		w := zip.NewWriter(&out)
		for file, b := range map[string][]byte{"envyard.exe": cli, "LICENSE": license} {
			f, err := w.Create(file)
			if err != nil {
				return "", nil, err
			}
			if _, err := f.Write(b); err != nil {
				return "", nil, err
			}
		}
		if err := w.Close(); err != nil {
			return "", nil, err
		}
		return name + ".zip", out.Bytes(), nil
	}
	w := tar.NewWriter(&out)
	for _, f := range []struct {
		name string
		mode fs.FileMode
		data []byte
	}{{"envyard", 0o755, cli}, {"LICENSE", 0o644, license}} {
		if err := w.WriteHeader(&tar.Header{Name: f.name, Mode: int64(f.mode), Size: int64(len(f.data))}); err != nil {
			return "", nil, err
		}
		if _, err := w.Write(f.data); err != nil {
			return "", nil, err
		}
	}
	if err := w.Close(); err != nil {
		return "", nil, err
	}
	return name + ".tar.gz", gzipped(out.Bytes()), nil
}
