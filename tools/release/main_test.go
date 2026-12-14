package main

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"io"
	"testing"
)

func TestPack(t *testing.T) {
	name, b, err := pack("1.0.0", "windows", "amd64", []byte("cli"), []byte("license"))
	if err != nil || name != "envyard-1.0.0-windows-amd64.zip" {
		t.Fatal(name, err)
	}
	z, err := zip.NewReader(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	if f, err := z.Open("envyard.exe"); err != nil {
		t.Error(err)
	} else if got, _ := io.ReadAll(f); string(got) != "cli" {
		t.Errorf("envyard.exe = %q", got)
	}

	name, b, err = pack("1.0.0", "darwin", "arm64", []byte("cli"), []byte("license"))
	if err != nil || name != "envyard-1.0.0-darwin-arm64.tar.gz" {
		t.Fatal(name, err)
	}
	g, err := gzip.NewReader(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	r := tar.NewReader(g)
	h, err := r.Next()
	if err != nil || h.Name != "envyard" || h.Mode != 0o755 {
		t.Fatalf("%+v, %v", h, err)
	}
	if got, _ := io.ReadAll(r); string(got) != "cli" {
		t.Errorf("envyard = %q", got)
	}
}
