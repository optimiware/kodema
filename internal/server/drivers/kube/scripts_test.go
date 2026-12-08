package kube_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"testing"

	runtimekube "github.com/optimiware/kodema/internal/adapter/runtime/kube"
	"github.com/optimiware/kodema/internal/control/workspace"
)

func TestScriptsConfigMapAndJobProjectionRESTWire(t *testing.T) {
	scriptKeyDeploy := "s-0123456789abcdef0123456789abcdef"
	scriptKeyHelper := "s-fedcba9876543210fedcba9876543210"
	binaryPayload := []byte{0x7f, 'E', 'L', 'F', 0x00, 0xff, 0xfe, 0x80, '\n'}
	data := map[string][]byte{
		scriptKeyDeploy: []byte("#!/bin/sh\necho hi\n"),
		scriptKeyHelper: binaryPayload,
	}

	var sentCM map[string]any
	var sentJob map[string]any
	putCalls := 0
	api := newAPI(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		switch {
		case r.Method == http.MethodPost && r.URL.Path == configMapsPath():
			putCalls++
			if putCalls == 1 {
				if err := json.Unmarshal(body, &sentCM); err != nil {
					t.Errorf("unmarshal ConfigMap: %v", err)
				}
				writeJSON(w, http.StatusCreated, map[string]any{
					"metadata":   map[string]any{"name": "kodema-scripts-abc", "namespace": testNamespace, "resourceVersion": "1"},
					"immutable":  true,
					"binaryData": sentCM["binaryData"],
				})
				return
			}
			// Simulate idempotent retry hitting 409 Conflict -> GET -> sameBytes check.
			writeJSON(w, http.StatusConflict, map[string]any{"message": "already exists"})
		case r.Method == http.MethodGet && r.URL.Path == configMapsPath()+"/kodema-scripts-abc":
			writeJSON(w, http.StatusOK, map[string]any{
				"metadata":   map[string]any{"name": "kodema-scripts-abc", "namespace": testNamespace, "resourceVersion": "1"},
				"immutable":  true,
				"binaryData": sentCM["binaryData"],
			})
		case r.Method == http.MethodPost && r.URL.Path == jobsPath():
			if err := json.Unmarshal(body, &sentJob); err != nil {
				t.Errorf("unmarshal Job: %v", err)
			}
			writeJSON(w, http.StatusCreated, map[string]any{
				"metadata": map[string]any{"name": "kodema-job-scripts", "namespace": testNamespace, "uid": "uid-1"},
			})
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	cluster := newClusterFor(t, api)

	cmInput := runtimekube.ConfigMap{
		Name:      "kodema-scripts-abc",
		Namespace: testNamespace,
		Immutable: true,
		Data:      data,
	}
	created, err := cluster.PutConfigMap(context.Background(), cmInput)
	if err != nil {
		t.Fatalf("PutConfigMap create: %v", err)
	}
	wireBinary, ok := sentCM["binaryData"].(map[string]any)
	if !ok || len(wireBinary) != 2 {
		t.Fatalf("wire binaryData = %v; want 2 entries", sentCM["binaryData"])
	}
	if _, ok := wireBinary[scriptKeyDeploy]; !ok {
		t.Fatalf("wire binaryData did not preserve verbatim valid key %q: %v", scriptKeyDeploy, wireBinary)
	}
	if string(created.Data[scriptKeyDeploy]) != string(data[scriptKeyDeploy]) {
		t.Fatalf("decoded data mismatch: %q", created.Data[scriptKeyDeploy])
	}
	if string(created.Data[scriptKeyHelper]) != string(binaryPayload) {
		t.Fatalf("decoded binaryData mismatch: got %x; want %x", created.Data[scriptKeyHelper], binaryPayload)
	}

	// Idempotent retry on 409 Conflict succeeds because keys round-trip identically.
	if _, err := cluster.PutConfigMap(context.Background(), cmInput); err != nil {
		t.Fatalf("PutConfigMap idempotent retry: %v", err)
	}

	// Verify Job manifest projection preserves subdirectories and per-item modes.
	job := testJob()
	job.Name = "kodema-job-scripts"
	job.Spec.Volumes = append(job.Spec.Volumes, runtimekube.Volume{
		Name:          "scripts",
		MountPath:     workspace.ScriptsRoot,
		ConfigMapName: "kodema-scripts-abc",
		ReadOnly:      true,
		Items: []runtimekube.VolumeItem{
			{Key: scriptKeyDeploy, Path: "/kodema/scripts/deploy", Mode: 0o555},
			{Key: scriptKeyHelper, Path: "/kodema/scripts/lib/helper.sh", Mode: 0o444},
		},
	})
	if _, err := cluster.CreateJob(context.Background(), job); err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	spec := sentJob["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	vols := spec["volumes"].([]any)
	var scriptsVol map[string]any
	for _, raw := range vols {
		v := raw.(map[string]any)
		if v["name"] == "scripts" {
			scriptsVol = v
		}
	}
	if scriptsVol == nil {
		t.Fatalf("missing scripts volume in sent Job: %v", vols)
	}
	cmSpec := scriptsVol["configMap"].(map[string]any)
	items := cmSpec["items"].([]any)
	if len(items) != 2 {
		t.Fatalf("scripts volume items = %v; want 2", items)
	}
	first := items[0].(map[string]any)
	second := items[1].(map[string]any)
	if first["key"] != scriptKeyDeploy || first["path"] != "deploy" || int(first["mode"].(float64)) != 0o555 {
		t.Fatalf("item[0] = %v; want key=%s path=deploy mode=%d", first, scriptKeyDeploy, 0o555)
	}
	if second["key"] != scriptKeyHelper || second["path"] != "lib/helper.sh" || int(second["mode"].(float64)) != 0o444 {
		t.Fatalf("item[1] = %v; want key=%s path=lib/helper.sh mode=%d", second, scriptKeyHelper, 0o444)
	}
}
