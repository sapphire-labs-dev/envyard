//go:build release

package embedded

import _ "embed"

// tools/release writes it.
//
//go:embed envyard-runtime.gz
var compressed []byte
