package kube

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/optimiware/kodema/internal/control/workspace"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/engine/reconcile"
)

func TestKubeAdapter_DedicatedScriptsConfigMapKeysModesAndCleanup(t *testing.T) {
	ctx := context.Background()
	cluster := newFakeCluster()
	addTestNamespace(cluster)
	addTestClaim(t, cluster, testWorkspaceID())
	adapter := newTestAdapter(t, cluster, newFakeClock())

	req := testPrepareRequest()
	req.Container.Scripts = []definition.ScriptMount{{
		Repository: "platform/toolkit",
		Ref:        "refs/heads/main",
		Commit:     strings.Repeat("d", 40),
		Path:       "bin",
	}}
	req.Scripts = []reconcile.ScriptFile{
		{Path: "deploy", Data: []byte("#!/bin/sh\necho deploy\n"), Executable: true},
		{Path: "nested/sub/helper.sh", Data: []byte("HELPER=1\n"), Executable: false},
	}

	if _, err := adapter.Prepare(ctx, req); err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	if _, err := adapter.Start(ctx, reconcile.StartRequest{Identity: req.Identity, WorkspaceID: req.WorkspaceID}); err != nil {
		t.Fatalf("Start: %v", err)
	}

	cmName := scriptsConfigMapName(req.Identity.WorkloadID)
	cm, err := cluster.GetConfigMap(ctx, testNamespace, cmName)
	if err != nil {
		t.Fatalf("GetConfigMap(%s): %v", cmName, err)
	}
	if !cm.Immutable {
		t.Fatal("scripts ConfigMap must be immutable")
	}
	if len(cm.Data) != 2 {
		t.Fatalf("scripts ConfigMap data len = %d; want 2", len(cm.Data))
	}
	for k := range cm.Data {
		if strings.Contains(k, "/") {
			t.Fatalf("scripts ConfigMap key %q contains '/'", k)
		}
		if !strings.HasPrefix(k, "s-") || len(k) > 253 {
			t.Fatalf("unexpected scripts ConfigMap key %q", k)
		}
	}

	job := cluster.jobMustGet(t, testNamespace, workloadJobName(req.Identity.WorkloadID))
	vol := testVolumeAt(t, job.Spec, workspace.ScriptsRoot)
	if !vol.ReadOnly || vol.ConfigMapName != cmName || len(vol.Items) != 2 {
		t.Fatalf("scripts volume = %+v; want read-only ConfigMap %q with 2 items", vol, cmName)
	}
	byPath := make(map[string]VolumeItem, len(vol.Items))
	for _, item := range vol.Items {
		byPath[item.Path] = item
		if _, ok := cm.Data[item.Key]; !ok {
			t.Fatalf("volume item key %q missing from scripts ConfigMap", item.Key)
		}
	}
	if got := byPath["/kodema/scripts/deploy"]; got.Mode != 0o555 {
		t.Fatalf("deploy item = %+v; want mode 0555", got)
	}
	if got := byPath["/kodema/scripts/nested/sub/helper.sh"]; got.Mode != 0o444 {
		t.Fatalf("helper item = %+v; want mode 0444", got)
	}

	// Remove deletes the dedicated scripts ConfigMap alongside activation ConfigMap.
	cluster.setPods([]Pod{testTerminatedPod(req.Identity, "Succeeded", 0)})
	rem, err := adapter.Remove(ctx, reconcile.RemoveRequest{Identity: req.Identity, WorkspaceID: req.WorkspaceID})
	if err != nil || !rem.Removed {
		t.Fatalf("Remove = (%+v, %v); want Removed=true", rem, err)
	}
	if _, err := cluster.GetConfigMap(ctx, testNamespace, cmName); !errors.Is(err, ErrNotFound) {
		t.Fatalf("scripts ConfigMap still present after Remove: err=%v", err)
	}
}

func TestKubeAdapter_RefusesMutableScriptsConfigMapOnRetry(t *testing.T) {
	ctx := context.Background()
	cluster := newFakeCluster()
	addTestNamespace(cluster)
	addTestClaim(t, cluster, testWorkspaceID())
	adapter := newTestAdapter(t, cluster, newFakeClock())

	req := testPrepareRequest()
	req.Container.Scripts = []definition.ScriptMount{{
		Repository: "platform/toolkit",
		Ref:        "refs/heads/main",
		Commit:     strings.Repeat("d", 40),
		Path:       "bin",
	}}
	req.Scripts = []reconcile.ScriptFile{
		{Path: "deploy", Data: []byte("#!/bin/sh\necho deploy\n"), Executable: true},
	}

	// First prepare succeeds and records the immutable scripts ConfigMap.
	if _, err := adapter.Prepare(ctx, req); err != nil {
		t.Fatalf("first Prepare: %v", err)
	}
	cmName := scriptsConfigMapName(req.Identity.WorkloadID)
	stored, err := cluster.GetConfigMap(ctx, testNamespace, cmName)
	if err != nil {
		t.Fatalf("GetConfigMap: %v", err)
	}
	// Replace with a mutable ConfigMap carrying the same labels & bytes to
	// simulate a pre-existing mutable object encountered on retry.
	stored.Immutable = false
	cluster.configMaps[testNamespace+"/"+cmName] = stored

	// Fresh adapter (cold in-memory map) retries Prepare and must fail closed.
	retryAdapter := newTestAdapter(t, cluster, newFakeClock())
	_, err = retryAdapter.Prepare(ctx, req)
	if err == nil || !strings.Contains(err.Error(), "not immutable") {
		t.Fatalf("Prepare with mutable scripts ConfigMap = %v; want forbidden not immutable", err)
	}
}
