package process

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/optimiware/kodema/internal/control/workspace"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/engine/reconcile"
	"github.com/optimiware/kodema/internal/fault"
)

func TestProcessAdapter_ScriptMaterializationAndPathAppend(t *testing.T) {
	ctx := context.Background()
	fx := newFixture(t)
	req := fx.request
	req.Container.Scripts = []definition.ScriptMount{{
		Repository: "platform/toolkit",
		Ref:        "refs/heads/main",
		Commit:     strings.Repeat("e", 40),
		Path:       "bin",
	}}
	req.Scripts = []reconcile.ScriptFile{
		{Path: "deploy", Data: []byte("#!/bin/sh\necho ok\n"), Executable: true},
		{Path: "lib/common.sh", Data: []byte("X=1\n"), Executable: false},
	}

	if _, err := fx.adapter.Prepare(ctx, req); err != nil {
		t.Fatalf("Prepare: %v", err)
	}

	resourceRoot, err := ResourceRoot(fx.root, req.Identity.WorkloadID)
	if err != nil {
		t.Fatal(err)
	}
	deployPath := filepath.Join(resourceRoot, workspace.ScriptsRoot, "deploy")
	helperPath := filepath.Join(resourceRoot, workspace.ScriptsRoot, "lib", "common.sh")
	if info, err := fx.files.Stat(ctx, deployPath); err != nil || info.Mode().Perm() != 0o555 {
		t.Fatalf("deploy stat = (%v, %v); want 0555", info, err)
	}
	if info, err := fx.files.Stat(ctx, helperPath); err != nil || info.Mode().Perm() != 0o444 {
		t.Fatalf("helper stat = (%v, %v); want 0444", info, err)
	}

	// Mutating scripts on retry returns ChangedIdempotencyContent.
	mutated := req
	mutated.Scripts = []reconcile.ScriptFile{
		{Path: "deploy", Data: []byte("#!/bin/sh\necho changed\n"), Executable: true},
		{Path: "lib/common.sh", Data: []byte("X=1\n"), Executable: false},
	}
	if _, err := fx.adapter.Prepare(ctx, mutated); err == nil {
		t.Fatal("mutated Prepare succeeded; want ChangedIdempotencyContent")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.ChangedIdempotencyContent {
		t.Fatalf("mutated Prepare fault = (%q, %v); want ChangedIdempotencyContent", class, ok)
	}

	// Start appends scriptsDir to PATH via safe positional args.
	if _, err := fx.adapter.Start(ctx, reconcile.StartRequest{Identity: req.Identity, WorkspaceID: req.WorkspaceID}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if len(fx.executor.requests) != 1 {
		t.Fatalf("spawn count = %d; want 1", len(fx.executor.requests))
	}
	cmd := fx.executor.requests[0].Command
	if len(cmd) != 6 || cmd[0] != "/bin/sh" || cmd[1] != "-c" || !strings.Contains(cmd[2], `PATH="${PATH:-/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin}:$1"`) {
		t.Fatalf("unexpected spawn command: %q", cmd)
	}
	wantScriptsDir := hostPath(resourceRoot, workspace.ScriptsRoot)
	if cmd[4] != wantScriptsDir {
		t.Fatalf("spawn $1 = %q; want %q", cmd[4], wantScriptsDir)
	}
}
