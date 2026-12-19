package harness

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"sync"

	"github.com/optimiware/kodema/internal/apps/kit/servicekit"
	"github.com/optimiware/kodema/internal/id"
)

type storeLockEntry struct {
	mu   sync.Mutex
	refs int
}

var (
	storeLocksMu sync.Mutex
	storeLocks   = make(map[string]*storeLockEntry)
)

func acquireStoreLock(path string) func() {
	storeLocksMu.Lock()
	entry, ok := storeLocks[path]
	if !ok {
		entry = &storeLockEntry{}
		storeLocks[path] = entry
	}
	entry.refs++
	storeLocksMu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		storeLocksMu.Lock()
		entry.refs--
		if entry.refs == 0 && storeLocks[path] == entry {
			delete(storeLocks, path)
		}
		storeLocksMu.Unlock()
	}
}

// FileStateStore persists thread_id -> session_id mappings and per-action
// completion records atomically on disk using temp+fsync+rename+dir-fsync
// and advisory flock(2) lock files.
type FileStateStore struct {
	tasksDir   string
	actionsDir string
	syncDir    func(string) error
}

var _ StateStore = (*FileStateStore)(nil)

// NewFileStateStore creates the state directories under directory and returns
// a durable store over them.
func NewFileStateStore(directory string) (*FileStateStore, error) {
	if directory == "" {
		return nil, fmt.Errorf("harness state store directory is empty")
	}
	cleaned := filepath.Clean(directory)
	abs, err := filepath.Abs(cleaned)
	if err != nil {
		return nil, fmt.Errorf("resolve harness state store directory: %w", err)
	}
	tasksDir := filepath.Join(abs, "threads")
	actionsDir := filepath.Join(abs, "actions")
	if err := os.MkdirAll(tasksDir, 0o700); err != nil {
		return nil, fmt.Errorf("create harness tasks state directory: %w", err)
	}
	if err := os.MkdirAll(actionsDir, 0o700); err != nil {
		return nil, fmt.Errorf("create harness actions state directory: %w", err)
	}
	return &FileStateStore{
		tasksDir:   tasksDir,
		actionsDir: actionsDir,
		syncDir:    servicekit.SyncDirectory,
	}, nil
}

// LoadTask reads the durable task -> session record. A missing record returns
// (zero, false, nil).
func (store *FileStateStore) LoadTask(ctx context.Context, tenant id.TenantID, project id.ProjectID, threadID string) (ThreadState, bool, error) {
	if err := ctx.Err(); err != nil {
		return ThreadState{}, false, err
	}
	if err := validateScope(tenant, project); err != nil {
		return ThreadState{}, false, err
	}
	if !ValidSafePathSlug(threadID) {
		return ThreadState{}, false, fmt.Errorf("harness task id %q is invalid", threadID)
	}
	path := store.taskPath(tenant, project, threadID)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return ThreadState{}, false, nil
	}
	if err != nil {
		return ThreadState{}, false, fmt.Errorf("read harness task state: %w", err)
	}
	var state ThreadState
	if err := json.Unmarshal(data, &state); err != nil {
		return ThreadState{}, false, fmt.Errorf("decode harness task state: %w", err)
	}
	if state.TenantID != tenant || state.ProjectID != project || state.ThreadID != threadID {
		return ThreadState{}, false, fmt.Errorf("harness task state scope does not match its slot")
	}
	state.UpdatedAt = servicekit.NormalizedTime(state.UpdatedAt)
	if err := state.Validate(); err != nil {
		return ThreadState{}, false, fmt.Errorf("invalid harness task state: %w", err)
	}
	return state, true, nil
}

// SaveTask atomically persists one task -> session record.
func (store *FileStateStore) SaveTask(ctx context.Context, state ThreadState) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	state.UpdatedAt = servicekit.NormalizedTime(state.UpdatedAt)
	if err := state.Validate(); err != nil {
		return err
	}
	path := store.taskPath(state.TenantID, state.ProjectID, state.ThreadID)
	return store.withLock(path, func() error {
		return store.writeJSON(store.tasksDir, path, state)
	})
}

// LoadAction reads one per-action idempotency/completion record. A missing
// record returns (zero, false, nil).
func (store *FileStateStore) LoadAction(ctx context.Context, tenant id.TenantID, project id.ProjectID, executionID, actionID string) (ActionRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return ActionRecord{}, false, err
	}
	if err := validateScope(tenant, project); err != nil {
		return ActionRecord{}, false, err
	}
	if _, err := id.ParseExecutionID(executionID); err != nil {
		return ActionRecord{}, false, fmt.Errorf("harness action execution_id %q is invalid: %w", executionID, err)
	}
	if _, err := id.ParseActionID(actionID); err != nil {
		return ActionRecord{}, false, fmt.Errorf("harness action action_id %q is invalid: %w", actionID, err)
	}
	path := store.actionPath(tenant, project, executionID, actionID)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return ActionRecord{}, false, nil
	}
	if err != nil {
		return ActionRecord{}, false, fmt.Errorf("read harness action record: %w", err)
	}
	var record ActionRecord
	if err := json.Unmarshal(data, &record); err != nil {
		return ActionRecord{}, false, fmt.Errorf("decode harness action record: %w", err)
	}
	if record.TenantID != tenant || record.ProjectID != project || record.ExecutionID != executionID || record.ActionID != actionID {
		return ActionRecord{}, false, fmt.Errorf("harness action record scope does not match its slot")
	}
	record.UpdatedAt = servicekit.NormalizedTime(record.UpdatedAt)
	if err := record.Validate(); err != nil {
		return ActionRecord{}, false, fmt.Errorf("invalid harness action record: %w", err)
	}
	return record, true, nil
}

// LockPush uses a separate per-action flock so a holder can still SaveAction.
// Process death releases the lock. A timeout is never evidence of a crash.
func (store *FileStateStore) LockPush(ctx context.Context, tenant id.TenantID, project id.ProjectID, executionID, actionID string) (ActionRecord, func(), error) {
	if err := ctx.Err(); err != nil {
		return ActionRecord{}, nil, err
	}
	path := store.actionPath(tenant, project, executionID, actionID)
	release, err := servicekit.AcquireFileLock(path+".push.lock", store.syncDir)
	if err != nil {
		return ActionRecord{}, nil, fmt.Errorf("lock managed push: %w", err)
	}
	record, _, err := store.LoadAction(ctx, tenant, project, executionID, actionID)
	if err != nil {
		release()
		return ActionRecord{}, nil, err
	}
	return record, release, nil
}

// SaveAction atomically persists one per-action completion/idempotency record.
func (store *FileStateStore) SaveAction(ctx context.Context, record ActionRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	record.UpdatedAt = servicekit.NormalizedTime(record.UpdatedAt)
	if err := record.Validate(); err != nil {
		return err
	}
	path := store.actionPath(record.TenantID, record.ProjectID, record.ExecutionID, record.ActionID)
	return store.withLock(path, func() error {
		current, _, err := store.LoadAction(ctx, record.TenantID, record.ProjectID, record.ExecutionID, record.ActionID)
		if err != nil {
			return err
		}
		if !canAdvanceAction(current, record) {
			return fmt.Errorf("%w: cannot replace harness checkpoint %q with %q", servicekit.ErrStaleVersion, current.Stage, record.Stage)
		}
		return store.writeJSON(store.actionsDir, path, record)
	})
}

// The read and comparison must share the write lock, including for failure
// counters and terminal errors produced by an adapter with an older snapshot.
// Even identical duplicate intents must lose: a successful save permits Git.
func canAdvanceAction(current, next ActionRecord) bool {
	if current.Resolved || current.Stage == ActionStageResolved {
		return false
	}
	if current.Stage == ActionStageFailureReady {
		return next.Stage == ActionStageResolved && next.Resolved && !next.Pushed && len(next.Outputs) == 0 &&
			next.Failure != nil && *current.Failure == *next.Failure && sameActionEffect(current, next)
	}
	if current.Lease == nil {
		if next.Stage == ActionStageFailureReady {
			return current.Stage == "" && !current.Pushed && next.Lease == nil
		}
		if next.Lease == nil {
			return next.Stage != "" || (current.Stage == "" && !current.Pushed && next.FailedAttempts >= current.FailedAttempts)
		}
		if current.Stage != "" || current.Pushed || next.Resolved || next.Pushed {
			return false
		}
		// A no-op has no external mutation and skips the intent.
		return next.Stage == ActionStagePushIntent ||
			next.Stage == ActionStagePushed && next.Candidate == next.Lease.OldTip && next.Candidate != ""
	}
	if !sameActionEffect(current, next) || next.Resolved != (next.Stage == ActionStageResolved) {
		return false
	}
	switch current.Stage {
	case ActionStagePushIntent:
		// An unconfirmed effect can only settle as an explicit failure.
		return next.Stage == ActionStagePushed && next.Pushed ||
			next.Stage == ActionStageFailureReady
	case ActionStagePushed:
		return next.Stage == ActionStageOutputsReady && current.Pushed == next.Pushed
	case ActionStageOutputsReady:
		return next.Stage == ActionStageResolved && current.Pushed == next.Pushed && maps.Equal(current.Outputs, next.Outputs)
	default:
		return false
	}
}

func sameActionEffect(current, next ActionRecord) bool {
	return current.ThreadID == next.ThreadID && current.ChildID == next.ChildID && current.Branch == next.Branch &&
		current.Candidate == next.Candidate && (current.Lease == next.Lease ||
		current.Lease != nil && next.Lease != nil && *current.Lease == *next.Lease)
}

func (store *FileStateStore) taskPath(tenant id.TenantID, project id.ProjectID, threadID string) string {
	sum := sha256.Sum256([]byte(string(tenant) + "\x00" + string(project) + "\x00" + threadID))
	return filepath.Join(store.tasksDir, hex.EncodeToString(sum[:])+".json")
}

func (store *FileStateStore) actionPath(tenant id.TenantID, project id.ProjectID, executionID, actionID string) string {
	sum := sha256.Sum256([]byte(string(tenant) + "\x00" + string(project) + "\x00" + executionID + "\x00" + actionID))
	return filepath.Join(store.actionsDir, hex.EncodeToString(sum[:])+".json")
}

func (store *FileStateStore) withLock(path string, fn func() error) error {
	unlock := acquireStoreLock(path)
	defer unlock()
	release, err := servicekit.AcquireFileLock(path+".lock", store.syncDir)
	if err != nil {
		return err
	}
	defer release()
	return fn()
}

func (store *FileStateStore) writeJSON(dir, path string, value any) error {
	return servicekit.WriteAtomicJSON(dir, ".harness-state-*", path, value, store.syncDir)
}

func validateScope(tenant id.TenantID, project id.ProjectID) error {
	if _, err := id.ParseTenantID(string(tenant)); err != nil {
		return fmt.Errorf("harness tenant %q is invalid: %w", tenant, err)
	}
	if _, err := id.ParseProjectID(string(project)); err != nil {
		return fmt.Errorf("harness project %q is invalid: %w", project, err)
	}
	return nil
}
