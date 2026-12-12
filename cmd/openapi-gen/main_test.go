package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
	"go.yaml.in/yaml/v3"
)

func TestOpenAPIGenWriteCheckAndRoundTrip(t *testing.T) {
	dir := t.TempDir()
	outPath := filepath.Join(dir, "openapi.yaml")

	var stderr bytes.Buffer
	if code := run([]string{"-out", outPath}, &stderr); code != 0 {
		t.Fatalf("write exited %d: %s", code, stderr.String())
	}

	// -check succeeds when file matches freshly generated output.
	stderr.Reset()
	if code := run([]string{"-check", "-out", outPath}, &stderr); code != 0 {
		t.Fatalf("check exited %d: %s", code, stderr.String())
	}

	// Deterministic across runs.
	first, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("read written file: %v", err)
	}
	if !strings.HasPrefix(string(first), generatedHeader) {
		t.Fatalf("missing generated header: %q", string(first[:min(len(first), 80)]))
	}
	if !bytes.HasSuffix(first, []byte("\n")) {
		t.Fatal("generated YAML does not end with trailing newline")
	}
	second, err := renderOpenAPIYAML()
	if err != nil {
		t.Fatalf("renderOpenAPIYAML: %v", err)
	}
	if !bytes.Equal(first, second) {
		t.Fatal("renderOpenAPIYAML is not deterministic")
	}

	// YAML parses back to the exact same semantic document as api.OpenAPIJSON().
	rawJSON, err := api.OpenAPIJSON()
	if err != nil {
		t.Fatalf("OpenAPIJSON: %v", err)
	}
	var wantDoc, gotDoc any
	if err := json.Unmarshal(rawJSON, &wantDoc); err != nil {
		t.Fatalf("unmarshal OpenAPIJSON: %v", err)
	}
	var yamlAny any
	if err := yaml.Unmarshal(first, &yamlAny); err != nil {
		t.Fatalf("unmarshal YAML: %v", err)
	}
	yamlJSON, err := json.Marshal(yamlAny)
	if err != nil {
		t.Fatalf("marshal YAML value to JSON: %v", err)
	}
	if err := json.Unmarshal(yamlJSON, &gotDoc); err != nil {
		t.Fatalf("unmarshal round-tripped JSON: %v", err)
	}
	if !reflect.DeepEqual(gotDoc, wantDoc) {
		t.Fatal("YAML round-trip drifted semantically from api.OpenAPIJSON()")
	}

	// -check fails clearly on drift.
	if err := os.WriteFile(outPath, append(first, []byte("# drift\n")...), 0o644); err != nil {
		t.Fatalf("inject drift: %v", err)
	}
	stderr.Reset()
	if code := run([]string{"-check", "-out", outPath}, &stderr); code == 0 {
		t.Fatal("check succeeded despite file drift")
	}
	if !strings.Contains(stderr.String(), "out of date") {
		t.Fatalf("drift stderr = %q; want 'out of date'", stderr.String())
	}

	// -check fails on missing file.
	stderr.Reset()
	if code := run([]string{"-check", "-out", filepath.Join(dir, "missing.yaml")}, &stderr); code == 0 {
		t.Fatal("check succeeded on missing file")
	}
}
