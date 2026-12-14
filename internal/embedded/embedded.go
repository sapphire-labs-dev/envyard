// Package embedded has the program that runs in the cluster, envyard-runtime, inside the released binaries. A build
// from the sources does not have it: Envyard compiles it when it needs it.
package embedded

import (
	"bytes"
	"compress/gzip"
	"io"
)

// Runtime is the program for Linux, on the same architecture as this binary; ok is false in a build from the sources.
func Runtime() (program []byte, ok bool, err error) {
	if len(compressed) == 0 {
		return nil, false, nil
	}
	r, err := gzip.NewReader(bytes.NewReader(compressed))
	if err != nil {
		return nil, true, err
	}
	program, err = io.ReadAll(r)
	return program, true, err
}

// Has tells whether this is a released binary.
func Has() bool { return len(compressed) > 0 }
