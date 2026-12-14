package main

import (
	"archive/zip"
	"bytes"
	"io"
	"testing"
)

func TestPack(t *testing.T) {
	texts := []file{{"LICENSE", 0o644, []byte("license")}}
	for _, x := range []struct{ system, arch, archive, program string }{
		{"windows", "amd64", "envyard-1.0.0-windows-amd64.zip", "envyard.exe"},
		{"darwin", "arm64", "envyard-1.0.0-darwin-arm64.zip", "envyard"},
	} {
		name, b, err := pack("1.0.0", x.system, x.arch, []byte("cli"), texts)
		if err != nil || name != x.archive {
			t.Fatal(name, err)
		}
		z, err := zip.NewReader(bytes.NewReader(b), int64(len(b)))
		if err != nil {
			t.Fatal(err)
		}
		if len(z.File) != 2 || z.File[0].Name != x.program || z.File[0].Mode() != 0o755 || z.File[1].Mode() != 0o644 {
			t.Errorf("%s: %+v", x.system, z.File)
		}
		f, err := z.File[0].Open()
		if err != nil {
			t.Fatal(err)
		}
		if got, _ := io.ReadAll(f); string(got) != "cli" {
			t.Errorf("%s = %q", x.program, got)
		}
	}
}
