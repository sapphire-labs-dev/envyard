package embedded

import (
	"bytes"
	"compress/gzip"
	"testing"
)

func TestRuntime(t *testing.T) {
	was := compressed
	defer func() { compressed = was }()

	compressed = nil
	if _, ok, err := Runtime(); ok || err != nil {
		t.Errorf("from the sources: %v, %v", ok, err)
	}
	var b bytes.Buffer
	w := gzip.NewWriter(&b)
	w.Write([]byte("program"))
	w.Close()
	compressed = b.Bytes()
	if p, ok, err := Runtime(); !ok || err != nil || string(p) != "program" {
		t.Errorf("released: %q, %v, %v", p, ok, err)
	}
	compressed = compressed[:len(compressed)-6]
	if _, ok, err := Runtime(); !ok || err == nil {
		t.Error("a damaged one is an error")
	}
}
