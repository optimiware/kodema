package podman

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/control/workspace"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/engine/reconcile"
	"github.com/optimiware/kodema/internal/id"
)

func TestPodmanScriptsContentAddressedReadOnlyAndReuse(t *testing.T) {
	fx := newFixture(t)
	mount := definition.ScriptMount{
		Repository: "platform/toolkit",
		Ref:        "refs/heads/main",
		Commit:     strings.Repeat("c", 40),
		Path:       "bin",
	}
	scripts := []reconcile.ScriptFile{
		{Path: "deploy", Data: []byte("#!/bin/sh\necho deploy\n"), Executable: true},
		{Path: "lib/util.sh", Data: []byte("UTIL=1\n"), Executable: false},
	}
	fx.request.Container.Scripts = []definition.ScriptMount{mount}
	fx.request.Scripts = scripts

	fx.prepare(t)
	fx.start(t)
	spec := fx.createdSpec(t)

	m, ok := mountAt(spec, workspace.ScriptsRoot)
	if !ok || m.Type != "bind" || !m.ReadOnly {
		t.Fatalf("scripts mount = %+v (ok=%v); want read-only bind", m, ok)
	}
	if filepath.Dir(m.Source) != filepath.Join(fx.root, scriptsDirectory) {
		t.Fatalf("scripts source %q is not under %q/%s", m.Source, fx.root, scriptsDirectory)
	}

	// Host directory and subdirectories are 0555; files are 0555 / 0444.
	if info, err := os.Lstat(m.Source); err != nil || info.Mode().Perm() != 0o555 {
		t.Fatalf("scripts root dir mode = %v (err=%v); want 0555", info.Mode().Perm(), err)
	}
	if info, err := os.Lstat(filepath.Join(m.Source, "lib")); err != nil || info.Mode().Perm() != 0o555 {
		t.Fatalf("scripts subdir mode = %v (err=%v); want 0555", info.Mode().Perm(), err)
	}
	if mode := hostFileMode(t, filepath.Join(m.Source, "deploy")); mode != 0o555 {
		t.Fatalf("deploy mode = %o; want 0555", mode)
	}
	if mode := hostFileMode(t, filepath.Join(m.Source, "lib", "util.sh")); mode != 0o444 {
		t.Fatalf("lib/util.sh mode = %o; want 0444", mode)
	}

	// Empty /kodema/scripts mount point created inside workload activation tree.
	if info, err := os.Stat(fx.hostPath(workspace.ScriptsRoot)); err != nil || !info.IsDir() {
		t.Fatalf("missing /kodema/scripts mount point: %v", err)
	}
	if entries, _ := os.ReadDir(fx.hostPath(workspace.ScriptsRoot)); len(entries) != 0 {
		t.Fatalf("/kodema/scripts mount point has %d entries; want empty", len(entries))
	}

	// Second workload with identical scripts reuses the shared host directory
	// without rewriting files.
	writesBefore := fx.files.callCount("WriteFile")
	second := fx.request
	second.Identity = reconcile.EffectIdentity{
		ExecutionID:    "exec-1",
		ActionID:       "action-2",
		WorkloadID:     "workload-2",
		IdempotencyKey: "idem-2",
	}
	if _, err := fx.adapter.Prepare(context.Background(), second); err != nil {
		t.Fatalf("Prepare second workload: %v", err)
	}
	// None of the new writes should touch .scripts/.
	for _, written := range fx.files.callsFor("WriteFile")[writesBefore:] {
		if strings.Contains(written, scriptsDirectory) {
			t.Fatalf("second workload rewrote shared script file %q", written)
		}
	}

	// Removing workload 1 keeps the shared content-addressed scripts dir intact.
	fx.seedExited(t, 0, true)
	if _, err := fx.adapter.Remove(context.Background(), reconcile.RemoveRequest{
		Identity:    fx.request.Identity,
		WorkspaceID: fx.request.WorkspaceID,
	}); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if !hostFileExists(t, filepath.Join(m.Source, "deploy")) {
		t.Fatal("Remove deleted shared content-addressed scripts directory")
	}

	// RemoveAll on the read-only 0555 host directory succeeds cleanly.
	if err := fx.files.RemoveAll(context.Background(), m.Source); err != nil {
		t.Fatalf("RemoveAll on 0555 scripts directory failed: %v", err)
	}
	if hostFileExists(t, m.Source) {
		t.Fatal("RemoveAll did not remove scripts directory")
	}
}

func TestPodmanScriptsConcurrentPrepareAcrossAdapters(t *testing.T) {
	fx := newFixture(t)
	// Second Adapter instance sharing the same host root simulates concurrent
	// controller processes materializing the exact same script digest.
	peerAdapter, err := New(Config{
		Libpod:    fx.libpod,
		Files:     fx.files,
		Root:      fx.root,
		KodemaURL: testKodemaURL,
		Cleanup:   CleanupPolicy{Attempts: 3, Backoff: time.Second},
		Clock:     fx.clock,
	})
	if err != nil {
		t.Fatalf("New peer adapter: %v", err)
	}

	mount := definition.ScriptMount{
		Repository: "platform/toolkit",
		Ref:        "refs/heads/main",
		Commit:     strings.Repeat("e", 40),
		Path:       "bin",
	}
	scripts := []reconcile.ScriptFile{
		{Path: "deploy", Data: []byte("#!/bin/sh\necho concurrent\n"), Executable: true},
		{Path: "lib/util.sh", Data: []byte("UTIL=concurrent\n"), Executable: false},
	}

	const workers = 8
	errs := make([]error, workers)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			req := fx.request
			req.Identity = reconcile.EffectIdentity{
				ExecutionID:    id.ExecutionID(fmt.Sprintf("exec-%d", idx)),
				ActionID:       id.ActionID(fmt.Sprintf("action-%d", idx)),
				WorkloadID:     id.WorkloadID(fmt.Sprintf("workload-%d", idx)),
				IdempotencyKey: fmt.Sprintf("idem-%d", idx),
			}
			req.Container.Scripts = []definition.ScriptMount{mount}
			req.Scripts = scripts
			adapter := fx.adapter
			if idx%2 == 1 {
				adapter = peerAdapter
			}
			<-start
			_, errs[idx] = adapter.Prepare(context.Background(), req)
		}(i)
	}
	close(start)
	wg.Wait()

	for i, prepareErr := range errs {
		if prepareErr != nil {
			t.Fatalf("concurrent Prepare[%d] failed: %v", i, prepareErr)
		}
	}
}
