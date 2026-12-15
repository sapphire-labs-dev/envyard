package flowyard

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// What the documentation shows as a scenario has to be one.
func TestScenariosOfTheDocumentation(t *testing.T) {
	for _, file := range []string{"README.md", "docs/reference.md"} {
		b, err := os.ReadFile(filepath.Join("..", "..", file))
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for i, block := range strings.Split(strings.ReplaceAll(string(b), "\r\n", "\n"), "```") {
			if i%2 == 0 || !strings.HasPrefix(block, "\n") || !strings.Contains(block, "\nScenario:") {
				continue
			}
			n++
			if !strings.Contains(block, "@flow") {
				block = "@flow('x')\n" + block
			}
			if _, diags := Parse(file, block); len(diags) > 0 {
				t.Errorf("%s: %v\n%s", file, diags, block)
			}
		}
		if n == 0 {
			t.Errorf("%s has no scenario", file)
		}
	}
}
