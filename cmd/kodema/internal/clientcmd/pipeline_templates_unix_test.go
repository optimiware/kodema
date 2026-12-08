//go:build unix

package clientcmd

import (
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/fault"
)

func TestLocalTemplateRefusesNonRegularFIFO(t *testing.T) {
	dir := t.TempDir()
	fifoPath := filepath.Join(dir, "pipe.yaml")
	if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}
	doc := []byte("actions:\n  - name: step\n    uses: ./pipe.yaml\n")
	_, err := pipeline.RenderPipelineYAML(doc, pipeline.RenderOptions{LocalBaseDir: dir})
	if err == nil {
		t.Fatal("expected FIFO template to be rejected")
	}
	if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
		t.Fatalf("fault class = %v (ok=%v); want invalid_input: %v", class, ok, err)
	}
	if !strings.Contains(err.Error(), "regular file") {
		t.Fatalf("error = %q; want regular file rejection", err.Error())
	}
}
