package workspace

import (
	"fmt"
	"os"

	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/engine/reconcile"
	"github.com/optimiware/kodema/internal/fault"
)

const (
	// ScriptsRoot is the read-only mount root for admitted Git-backed script
	// bundles (/kodema/scripts). The launcher appends it to PATH after
	// ToolboxRoot so mounted scripts can never shadow system commands or
	// /kodema/bin/kodema.
	ScriptsRoot = "/kodema/scripts"
	// ScriptFileMode is the explicit regular, read-only executable mode for
	// executable files projected under ScriptsRoot.
	ScriptFileMode os.FileMode = 0o555
)

// ScriptPath returns the confined in-container path (/kodema/scripts/<rel>)
// for one validated relative script file path.
func ScriptPath(rel string) (string, error) {
	if err := definition.ValidateScriptFilePath(rel); err != nil {
		return "", err
	}
	return ScriptsRoot + "/" + rel, nil
}

// ValidateScriptFiles validates a materialized script file set against the
// bounded count, unpacked byte size, confined relative path, reserved name,
// duplicate, and file-versus-directory collision rules.
func ValidateScriptFiles(files []reconcile.ScriptFile) error {
	if len(files) > definition.MaxScriptFiles {
		return fault.New(fault.InvalidInput,
			fmt.Sprintf("container declares %d script files; at most %d are allowed", len(files), definition.MaxScriptFiles))
	}
	seen := make(map[string]bool, len(files))
	var totalBytes int64
	for _, file := range files {
		if err := definition.ValidateScriptFilePath(file.Path); err != nil {
			return err
		}
		if seen[file.Path] {
			return fault.New(fault.InvalidInput, fmt.Sprintf("duplicate script file path %q", file.Path))
		}
		for existing := range seen {
			if pathsCollide(existing, file.Path) {
				return fault.New(fault.InvalidInput,
					fmt.Sprintf("script file path %q collides with %q", file.Path, existing))
			}
		}
		seen[file.Path] = true
		totalBytes += int64(len(file.Data))
		if totalBytes > definition.MaxScriptTotalBytes {
			return fault.New(fault.InvalidInput,
				fmt.Sprintf("script files exceed maximum total size of %d bytes", definition.MaxScriptTotalBytes))
		}
	}
	return nil
}

// ValidateScriptMountsMatch verifies that declared container script mounts and
// materialized script files are valid and consistent: declared mounts must be
// accompanied by materialized files, and every materialized file must satisfy
// ValidateScriptFiles.
func ValidateScriptMountsMatch(declared []definition.ScriptMount, files []reconcile.ScriptFile) error {
	if err := definition.ValidateScriptMounts(declared); err != nil {
		return err
	}
	if len(declared) > 0 && len(files) == 0 {
		return fault.New(fault.InvalidInput, "declared container script mounts require materialized script files")
	}
	if len(declared) == 0 && len(files) > 0 {
		return fault.New(fault.InvalidInput, "materialized script files require declared container script mounts")
	}
	return ValidateScriptFiles(files)
}
