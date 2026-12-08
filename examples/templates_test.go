package examples_test

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/fault"
)

func TestTemplatedPipelineExampleRendersAndValidates(t *testing.T) {
	const rel = "templates/ci-templated.yaml"
	raw := readExample(t, rel)
	if containsCredential(raw) {
		t.Fatalf("%s carries credential material", rel)
	}

	// Server-side (LocalBaseDir == "") refuses the local ./templates/local-lint.yaml ref.
	if _, err := pipeline.RenderPipelineYAML(raw, pipeline.RenderOptions{}); err == nil {
		t.Fatalf("%s must fail server-side rendering without LocalBaseDir", rel)
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
		t.Fatalf("%s server-side refusal class = %v (ok=%v); want invalid_input: %v", rel, class, ok, err)
	}

	// Local render expands built-ins and ./templates/local-lint.yaml into canonical flat YAML.
	rendered, err := pipeline.RenderPipelineYAML(raw, pipeline.RenderOptions{
		LocalBaseDir: examplePath("templates"),
	})
	if err != nil {
		t.Fatalf("RenderPipelineYAML(%s): %v", rel, err)
	}
	if bytes.Contains(rendered, []byte("uses:")) {
		t.Fatalf("%s rendered YAML still contains uses:\n%s", rel, rendered)
	}

	decoded, err := pipeline.Decode(rendered, pipeline.DefaultLimits)
	if err != nil {
		t.Fatalf("Decode rendered %s: %v", rel, err)
	}
	if err := definition.Validate(decoded); err != nil {
		t.Fatalf("definition.Validate(%s): %v", rel, err)
	}
	assertKinds(t, rel, decoded, "container", "container", "container", "request", "container")
	assertPinnedImages(t, rel, decoded)
	assertAssignment(t, rel, decoded.Actions[3])
	outputReference(t, rel, decoded.Actions[3], "candidate", "implement", "commit")
	outputReference(t, rel, decoded.Actions[3], "test_log", "verify", "test_log")
	outputReference(t, rel, decoded.Actions[3], "lint_log", "lint", "lint_log")

	// Validate README links and credential hygiene.
	readmePath := examplePath("templates/README.md")
	assertMarkdownLinksResolve(t, readmePath)
	if containsCredential(readExample(t, "templates/README.md")) {
		t.Fatalf("templates/README.md carries credential material")
	}
	if containsCredential(readExample(t, "templates/templates/local-lint.yaml")) {
		t.Fatalf("templates/templates/local-lint.yaml carries credential material")
	}

	// Every top-level .yaml/.yml file in examples/templates/ must render as a valid
	// pipeline so `kodema pipeline apply examples/templates/` succeeds cleanly.
	dir := examplePath("templates")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(examples/templates): %v", err)
	}
	for _, entry := range entries {
		if entry.IsDir() || strings.HasPrefix(entry.Name(), ".") {
			continue
		}
		if !strings.HasSuffix(entry.Name(), ".yaml") && !strings.HasSuffix(entry.Name(), ".yml") {
			continue
		}
		fileBytes, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", entry.Name(), err)
		}
		if _, err := pipeline.RenderPipelineYAML(fileBytes, pipeline.RenderOptions{LocalBaseDir: dir}); err != nil {
			t.Fatalf("top-level examples/templates/%s failed to render as a pipeline: %v", entry.Name(), err)
		}
	}
}
