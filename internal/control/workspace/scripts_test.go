package workspace_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/optimiware/kodema/internal/control/workspace"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/engine/reconcile"
	"github.com/optimiware/kodema/internal/fault"
)

func TestEntrypointScriptsPathOrderingAndBackwardsCompat(t *testing.T) {
	// Without toolbox or scripts: unchanged plain shell invocation.
	plain := workspace.Entrypoint("/kodema/script", workspace.Launch{})
	if !slices.Equal(plain, []string{"/bin/sh", "/kodema/script"}) {
		t.Fatalf("plain Entrypoint = %q; want [/bin/sh /kodema/script]", plain)
	}

	// With toolbox only: unchanged PATH without /kodema/scripts.
	toolboxOnly := workspace.Entrypoint("/kodema/script", workspace.Launch{Toolbox: true})
	if strings.Contains(strings.Join(toolboxOnly, " "), workspace.ScriptsRoot) {
		t.Fatalf("toolbox-only Entrypoint unexpectedly included %s: %q", workspace.ScriptsRoot, toolboxOnly)
	}

	// With toolbox + scripts: /kodema/scripts appended strictly AFTER /kodema/bin.
	both := workspace.Entrypoint("/kodema/script", workspace.Launch{Toolbox: true, Scripts: true, Outputs: true, FrameStreams: true})
	joined := strings.Join(both, " ")
	binIdx := strings.Index(joined, workspace.ToolboxRoot)
	scriptsIdx := strings.Index(joined, workspace.ScriptsRoot)
	if binIdx < 0 || scriptsIdx < 0 {
		t.Fatalf("Entrypoint missing bin or scripts: %q", both)
	}
	wantSegment := `export PATH="${PATH:+$PATH:}/kodema/bin:/kodema/scripts";`
	if !strings.Contains(joined, wantSegment) {
		t.Fatalf("Entrypoint %q does not contain %q", joined, wantSegment)
	}
	if scriptsIdx <= binIdx {
		t.Fatalf("ScriptsRoot appeared before ToolboxRoot in %q", joined)
	}

	// With scripts only (no toolbox): appends /kodema/scripts after image PATH.
	scriptsOnly := workspace.Entrypoint("/kodema/script", workspace.Launch{Scripts: true})
	wantScriptsOnly := []string{"/bin/sh", "-c", `export PATH="${PATH:+$PATH:}/kodema/scripts"; exec /bin/sh /kodema/script`}
	if !slices.Equal(scriptsOnly, wantScriptsOnly) {
		t.Fatalf("scripts-only Entrypoint = %q; want %q", scriptsOnly, wantScriptsOnly)
	}
}

func TestValidateScriptFilesAndMountsMatch(t *testing.T) {
	validFiles := []reconcile.ScriptFile{
		{Path: "deploy", Data: []byte("#!/bin/sh\necho ok\n"), Executable: true},
		{Path: "lib/common.sh", Data: []byte("helper() { echo hi; }\n"), Executable: false},
	}
	if err := workspace.ValidateScriptFiles(validFiles); err != nil {
		t.Fatalf("ValidateScriptFiles(valid) = %v", err)
	}

	// File/dir collision.
	colliding := []reconcile.ScriptFile{
		{Path: "tool", Data: []byte("a"), Executable: true},
		{Path: "tool/sub", Data: []byte("b"), Executable: true},
	}
	if err := workspace.ValidateScriptFiles(colliding); err == nil {
		t.Fatal("ValidateScriptFiles accepted file/dir collision")
	}

	// Reserved name "kodema".
	if err := workspace.ValidateScriptFiles([]reconcile.ScriptFile{{Path: "kodema", Data: []byte("x"), Executable: true}}); err == nil {
		t.Fatal("ValidateScriptFiles accepted reserved name 'kodema'")
	}

	// Exceeds file count cap (65 files).
	tooMany := make([]reconcile.ScriptFile, definition.MaxScriptFiles+1)
	for i := range tooMany {
		tooMany[i] = reconcile.ScriptFile{Path: "s" + string(rune('a'+i/26)) + string(rune('a'+i%26)), Data: []byte("x")}
	}
	if err := workspace.ValidateScriptFiles(tooMany); err == nil {
		t.Fatal("ValidateScriptFiles accepted >64 files")
	}

	// Exceeds byte cap (>512 KiB).
	tooBig := []reconcile.ScriptFile{{Path: "big", Data: make([]byte, definition.MaxScriptTotalBytes+1)}}
	if err := workspace.ValidateScriptFiles(tooBig); err == nil {
		t.Fatal("ValidateScriptFiles accepted >512 KiB")
	}

	// Declared mounts without materialized files refused.
	err := workspace.ValidateScriptMountsMatch([]definition.ScriptMount{{Repository: "platform/toolkit"}}, nil)
	if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
		t.Fatalf("ValidateScriptMountsMatch(declared, nil) = (%v, %q); want invalid_input", err, class)
	}

	// Materialized files without declared mounts refused symmetrically.
	err = workspace.ValidateScriptMountsMatch(nil, []reconcile.ScriptFile{{Path: "deploy", Data: []byte("x"), Executable: true}})
	if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
		t.Fatalf("ValidateScriptMountsMatch(nil, files) = (%v, %q); want invalid_input", err, class)
	}

	// Non-UTF-8 and case-variant .GIT paths refused.
	if err := workspace.ValidateScriptFiles([]reconcile.ScriptFile{{Path: "bad-\x80", Data: []byte("x")}}); err == nil {
		t.Fatal("ValidateScriptFiles accepted non-UTF-8 filename")
	}
	if err := workspace.ValidateScriptFiles([]reconcile.ScriptFile{{Path: ".GIT/config", Data: []byte("x")}}); err == nil {
		t.Fatal("ValidateScriptFiles accepted .GIT segment")
	}
}
