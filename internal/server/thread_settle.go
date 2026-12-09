package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/optimiware/kodema/internal/control/kv"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/task"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

const (
	defaultThreadSettlerWorkers   = 4
	defaultThreadSettlerQueueSize = 256
	defaultThreadSettleTimeout    = 30 * time.Second

	threadSystemEventMetaKey = "system_event"
	threadSystemEventSettled = "thread.settled"
)

// threadSettlerConfig supplies the dependencies for the post-commit idempotent
// thread room settler.
type threadSettlerConfig struct {
	Bus           thread.ThreadBus
	Tasks         threadTaskReader
	Store         store.Executor
	KV            kv.ObjectStore
	Clock         Clock
	Logger        *slog.Logger
	Workers       int
	QueueSize     int
	MaxChunkBytes int
}

type settleJob struct {
	room  thread.Room
	state task.State
}

// threadSettler archives settled task thread rooms to immutable content-addressed
// KV objects, appends a single deterministic summary comment to task_messages,
// broadcasts the final settled decision frame, and purges the live room.
//
// It is triggered asynchronously post-commit from all three task settlement
// paths (task.complete, task.cancel, and taskSettlement/task.Progress), never
// blocks or rolls back Postgres task transitions, and converges idempotently
// across multiple replicas.
type threadSettler struct {
	bus           thread.ThreadBus
	tasks         threadTaskReader
	store         store.Executor
	kv            kv.ObjectStore
	clock         Clock
	logger        *slog.Logger
	maxChunkBytes int

	ctx    context.Context
	cancel context.CancelFunc

	mu       sync.Mutex
	closed   bool
	inFlight map[thread.Room]struct{}
	pending  map[thread.Room]task.State
	queue    chan settleJob

	closeOnce sync.Once
	wg        sync.WaitGroup
}

func newThreadSettler(cfg threadSettlerConfig) (*threadSettler, error) {
	switch {
	case cfg.Bus == nil:
		return nil, fault.New(fault.InvalidInput, "thread settler requires a thread bus")
	case cfg.Tasks == nil:
		return nil, fault.New(fault.InvalidInput, "thread settler requires a task reader")
	case cfg.Store == nil:
		return nil, fault.New(fault.InvalidInput, "thread settler requires a store executor")
	case cfg.KV == nil:
		return nil, fault.New(fault.InvalidInput, "thread settler requires a kv object store")
	case cfg.Clock == nil:
		return nil, fault.New(fault.InvalidInput, "thread settler requires a clock")
	}
	workers := cfg.Workers
	if workers <= 0 {
		workers = defaultThreadSettlerWorkers
	}
	queueSize := cfg.QueueSize
	if queueSize <= 0 {
		queueSize = defaultThreadSettlerQueueSize
	}
	maxChunk := cfg.MaxChunkBytes
	if maxChunk <= 0 || maxChunk > kv.MaxValueBytes {
		maxChunk = kv.MaxValueBytes
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	ctx, cancel := context.WithCancel(context.Background())
	settler := &threadSettler{
		bus:           cfg.Bus,
		tasks:         cfg.Tasks,
		store:         cfg.Store,
		kv:            cfg.KV,
		clock:         cfg.Clock,
		logger:        logger,
		maxChunkBytes: maxChunk,
		ctx:           ctx,
		cancel:        cancel,
		inFlight:      make(map[thread.Room]struct{}),
		pending:       make(map[thread.Room]task.State),
		queue:         make(chan settleJob, queueSize),
	}
	for range workers {
		settler.wg.Add(1)
		go settler.worker()
	}
	return settler, nil
}

// Trigger schedules asynchronous thread room settlement for one terminal task.
// It never blocks the caller and coalesces duplicate triggers for the same
// (scope, taskID) while a settlement is already queued or in flight.
func (s *threadSettler) Trigger(scope tenancy.Scope, taskID id.TaskID, state task.State) {
	if s == nil {
		return
	}
	room := thread.Room{Scope: scope, TaskID: taskID}
	if err := room.Validate(); err != nil {
		return
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	if _, active := s.inFlight[room]; active {
		s.pending[room] = state
		s.mu.Unlock()
		return
	}
	s.inFlight[room] = struct{}{}
	select {
	case s.queue <- settleJob{room: room, state: state}:
		s.mu.Unlock()
	default:
		delete(s.inFlight, room)
		s.mu.Unlock()
		s.logger.Warn("thread settlement queue full; dropping settlement trigger",
			"tenant_id", string(scope.TenantID),
			"project_id", string(scope.ProjectID),
			"task_id", string(taskID))
	}
}

// Close stops accepting new settlement triggers, drains queued work (or cancels
// if ctx expires), and waits for all worker goroutines to exit cleanly.
func (s *threadSettler) Close(ctx context.Context) error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		close(s.queue)
		s.mu.Unlock()
	})

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		s.cancel()
		close(done)
	}()

	if ctx == nil {
		<-done
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		s.cancel()
		<-done
		return ctx.Err()
	}
}

func (s *threadSettler) worker() {
	defer s.wg.Done()
	for job := range s.queue {
		current := job
		for {
			runCtx, cancel := context.WithTimeout(s.ctx, defaultThreadSettleTimeout)
			if err := s.SettleNow(runCtx, current.room.Scope, current.room.TaskID, current.state); err != nil && s.ctx.Err() == nil {
				s.logger.Warn("thread room settlement failed",
					"tenant_id", string(current.room.Scope.TenantID),
					"project_id", string(current.room.Scope.ProjectID),
					"task_id", string(current.room.TaskID),
					"error", err)
			}
			cancel()

			s.mu.Lock()
			nextState, rerun := s.pending[current.room]
			if rerun && !s.closed && s.ctx.Err() == nil {
				delete(s.pending, current.room)
				current.state = nextState
				s.mu.Unlock()
				continue
			}
			delete(s.pending, current.room)
			delete(s.inFlight, current.room)
			s.mu.Unlock()
			break
		}
	}
}

// SettleNow synchronously archives a settled task's thread room to KV, records
// one deterministic summary message in task_messages, broadcasts the final
// settled decision frame, and purges the live room. It is idempotent across
// retries and concurrent replicas.
func (s *threadSettler) SettleNow(ctx context.Context, scope tenancy.Scope, taskID id.TaskID, state task.State) error {
	if s == nil {
		return fault.New(fault.InternalFailure, "thread settler is nil")
	}
	room := thread.Room{Scope: scope, TaskID: taskID}
	if err := room.Validate(); err != nil {
		return err
	}

	// 1. Read authoritative task state from durable store.
	taskView, err := s.tasks.Get(ctx, scope, taskID)
	if err != nil {
		return err
	}
	if taskView.Scope != scope {
		return fault.New(fault.NotFound, "task is not present in this scope")
	}
	if !isTaskSettled(taskView.State) {
		return nil
	}
	resolvedState := taskView.State
	if !resolvedState.Valid() && isTaskSettled(state) {
		resolvedState = state
	}

	// Check ONLY whether this lifecycle version's deterministic archive row
	// already exists so neither forged comments nor earlier lifecycle stages
	// can skip or hijack archival.
	archiveMsgID := threadArchiveMessageID(scope, taskID, taskView.LifecycleVersion)
	if _, readErr := s.store.Read(ctx, scope, "task_messages", archiveMsgID); readErr == nil {
		s.purgeBestEffort(ctx, room)
		return nil
	} else if class, ok := fault.ClassOf(readErr); !ok || class != fault.NotFound {
		return readErr
	}

	// 2. Read all durable frames from the thread bus. If the bus/NATS is down,
	// return error without disturbing durable Postgres task state.
	frames, err := s.bus.ReadFrames(ctx, room, 0, 0)
	if err != nil {
		s.logger.Warn("thread room read failed during settlement",
			"tenant_id", string(scope.TenantID),
			"project_id", string(scope.ProjectID),
			"task_id", string(taskID),
			"error", err)
		return err
	}

	now := s.clock.Now().UTC()
	if len(frames) == 0 {
		// Unused room: notify any open live subscribers and purge without
		// writing an empty KV archive or summary comment.
		s.publishSettledDecision(ctx, room, taskView.LifecycleVersion, resolvedState, now, fmt.Sprintf("Task %s with no thread frames.", resolvedState), nil)
		s.purgeBestEffort(ctx, room)
		return nil
	}

	// 3. Sort frames deterministically by (Seq, ID) and serialize to NDJSON
	// chunks bounded to <= maxChunkBytes (16 MiB).
	sorted := make([]thread.Frame, len(frames))
	copy(sorted, frames)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].Seq != sorted[j].Seq {
			return sorted[i].Seq < sorted[j].Seq
		}
		return sorted[i].ID < sorted[j].ID
	})

	chunks, err := marshalArchiveChunks(sorted, s.maxChunkBytes)
	if err != nil {
		return err
	}

	// 4. Persist each NDJSON chunk to the immutable content-addressed KV store.
	archiveRefs := make([]string, 0, len(chunks))
	for _, chunk := range chunks {
		meta, err := s.putArchiveChunk(ctx, scope, chunk, now)
		if err != nil {
			return err
		}
		ref, err := thread.ArchiveRef(meta.Key)
		if err != nil {
			return err
		}
		archiveRefs = append(archiveRefs, ref)
	}

	// 5. Append one deterministic summary comment to task_messages.
	summaryBody := fmt.Sprintf("Thread room archived on task %s (%d frames).", resolvedState, len(sorted))
	if err := s.appendArchiveMessage(ctx, scope, taskView, summaryBody, archiveRefs, now); err != nil {
		return err
	}

	// 6. Publish final settled decision frame (best-effort, deterministic ID).
	frameRefs := archiveRefs
	if len(frameRefs) > thread.MaxRefs {
		frameRefs = frameRefs[:thread.MaxRefs]
	}
	s.publishSettledDecision(ctx, room, taskView.LifecycleVersion, resolvedState, now, summaryBody, frameRefs)

	// 7. Purge the live room idempotently (best-effort).
	s.purgeBestEffort(ctx, room)
	return nil
}

func (s *threadSettler) putArchiveChunk(ctx context.Context, scope tenancy.Scope, data []byte, now time.Time) (kv.Metadata, error) {
	key := kv.KeyFor(data)
	rowID, err := kv.RowID(scope, key)
	if err != nil {
		return kv.Metadata{}, err
	}
	record := kv.PutRecord{
		RowID: rowID,
		Metadata: kv.Metadata{
			Key:         key,
			Scope:       scope,
			ContentType: "application/x-ndjson",
			SizeBytes:   int64(len(data)),
			CreatedBy:   id.PrincipalID(thread.SystemAuthor),
			CreatedAt:   now,
		},
		Data: data,
	}
	meta, _, err := s.kv.Put(ctx, record)
	if err == nil {
		return meta, nil
	}
	// If another replica raced putting identical bytes concurrently, converge
	// idempotently after verifying the stored object matches.
	if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
		existing, getErr := s.kv.Get(ctx, scope, key)
		if getErr == nil && bytes.Equal(existing.Data, data) {
			return existing.Metadata, nil
		}
	}
	return kv.Metadata{}, err
}

func (s *threadSettler) appendArchiveMessage(
	ctx context.Context,
	scope tenancy.Scope,
	taskView task.Task,
	body string,
	archiveRefs []string,
	now time.Time,
) error {
	msgID := threadArchiveMessageID(scope, taskView.ID, taskView.LifecycleVersion)

	// Fast-path idempotency check: if the deterministic message row already
	// exists, another replica already committed it.
	if _, err := s.store.Read(ctx, scope, "task_messages", msgID); err == nil {
		return nil
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
		return err
	}

	encodedRefs, err := json.Marshal(archiveRefs)
	if err != nil {
		return fault.Wrap(fault.InternalFailure, "failed to encode archive refs", err)
	}

	const maxAttempts = 3
	current := taskView
	for attempt := 0; attempt < maxAttempts; attempt++ {
		var (
			locks  []store.Lock
			writes []store.Write
		)
		if current.ContentVersion > 0 {
			locks = []store.Lock{{
				Table:  "tasks",
				IDs:    []string{string(current.ID)},
				Expect: map[string]any{"content_version": int64(current.ContentVersion)},
			}}
			writes = append(writes, store.Write{
				Table:  "tasks",
				ID:     string(current.ID),
				Expect: map[string]any{"content_version": int64(current.ContentVersion)},
				Values: map[string]any{"content_version": int64(current.ContentVersion + 1)},
			})
		} else {
			locks = []store.Lock{{
				Table: "tasks",
				IDs:   []string{string(current.ID)},
			}}
		}
		writes = append(writes, store.Write{
			Table:  "task_messages",
			ID:     msgID,
			Insert: true,
			Values: map[string]any{
				"task_id":   string(current.ID),
				"author_id": thread.SystemAuthor,
				"at":        now,
				"body":      body,
				"refs":      encodedRefs,
			},
		})

		_, execErr := s.store.Execute(ctx, scope, store.Unit{
			Locks:  locks,
			Writes: writes,
		})
		if execErr == nil {
			return nil
		}
		if class, ok := fault.ClassOf(execErr); !ok || class != fault.VersionConflict {
			return execErr
		}
		// Check whether a concurrent replica already inserted the deterministic
		// archive message row for this lifecycle version.
		if _, readErr := s.store.Read(ctx, scope, "task_messages", msgID); readErr == nil {
			return nil
		}
		// Otherwise content_version moved concurrently; reload task and retry.
		refreshed, getErr := s.tasks.Get(ctx, scope, taskView.ID)
		if getErr != nil {
			return getErr
		}
		current = refreshed
	}
	return fault.New(fault.VersionConflict, "failed to append thread archive message after retries")
}

func (s *threadSettler) publishSettledDecision(
	ctx context.Context,
	room thread.Room,
	lifecycleVersion uint64,
	state task.State,
	now time.Time,
	body string,
	refs []string,
) {
	frame := thread.Frame{
		ID:     settledDecisionFrameID(room.TaskID, lifecycleVersion),
		TS:     now,
		Kind:   thread.KindDecision,
		Author: thread.SystemAuthor,
		Body:   body,
		Refs:   refs,
		Meta: map[string]string{
			"verdict":                "settled",
			"state":                  string(state),
			threadSystemEventMetaKey: threadSystemEventSettled,
		},
	}
	if _, err := s.bus.PublishFrame(ctx, room, frame); err != nil {
		s.logger.Warn("thread settled decision frame publish failed",
			"tenant_id", string(room.Scope.TenantID),
			"project_id", string(room.Scope.ProjectID),
			"task_id", string(room.TaskID),
			"error", err)
	}
}

func (s *threadSettler) purgeBestEffort(ctx context.Context, room thread.Room) {
	if err := s.bus.Purge(ctx, room); err != nil {
		s.logger.Warn("thread room purge failed",
			"tenant_id", string(room.Scope.TenantID),
			"project_id", string(room.Scope.ProjectID),
			"task_id", string(room.TaskID),
			"error", err)
	}
}

func threadArchiveMessageIDPrefix(scope tenancy.Scope, taskID id.TaskID) string {
	hasher := sha256.New()
	hasher.Write([]byte("task-message:thread-archive:"))
	hasher.Write([]byte(scope.TenantID))
	hasher.Write([]byte{0})
	hasher.Write([]byte(scope.ProjectID))
	hasher.Write([]byte{0})
	hasher.Write([]byte(taskID))
	sum := hasher.Sum(nil)
	return "tmsg-thread-archive-" + hex.EncodeToString(sum[:12]) + "-v"
}

func threadArchiveMessageID(scope tenancy.Scope, taskID id.TaskID, lifecycleVersion uint64) string {
	return threadArchiveMessageIDPrefix(scope, taskID) + strconv.FormatUint(lifecycleVersion, 10)
}

func settledDecisionFrameID(taskID id.TaskID, lifecycleVersion uint64) string {
	candidate := fmt.Sprintf("settled-%s-v%d", taskID, lifecycleVersion)
	if len(candidate) <= thread.MaxIDBytes {
		return candidate
	}
	sum := sha256.Sum256([]byte(candidate))
	return "settled-" + hex.EncodeToString(sum[:16])
}

// marshalArchiveChunks encodes sorted durable frames as canonical NDJSON
// split strictly on newline boundaries into chunks of at most maxChunkBytes.
func marshalArchiveChunks(frames []thread.Frame, maxChunkBytes int) ([][]byte, error) {
	if maxChunkBytes <= 0 {
		maxChunkBytes = kv.MaxValueBytes
	}
	var (
		chunks  [][]byte
		current bytes.Buffer
	)
	for _, frame := range frames {
		line, err := json.Marshal(frame.ToAPI())
		if err != nil {
			return nil, fault.Wrap(fault.InternalFailure, "failed to marshal archive frame", err)
		}
		line = append(line, '\n')
		if len(line) > maxChunkBytes {
			return nil, fault.New(fault.InvalidInput, fmt.Sprintf("single archive frame (%d bytes) exceeds chunk limit (%d bytes)", len(line), maxChunkBytes))
		}
		if current.Len() > 0 && current.Len()+len(line) > maxChunkBytes {
			chunkCopy := make([]byte, current.Len())
			copy(chunkCopy, current.Bytes())
			chunks = append(chunks, chunkCopy)
			current.Reset()
		}
		current.Write(line)
	}
	if current.Len() > 0 {
		chunkCopy := make([]byte, current.Len())
		copy(chunkCopy, current.Bytes())
		chunks = append(chunks, chunkCopy)
	}
	return chunks, nil
}
