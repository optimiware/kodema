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
	Tasks         threadEntityReader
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
	state thread.State
}

// threadSettler archives settled task thread rooms to immutable content-addressed
// KV objects, appends a single deterministic summary comment to thread_messages,
// broadcasts the final settled decision frame, and purges the live room.
//
// It is triggered asynchronously post-commit from all three task settlement
// paths (thread.complete, thread.cancel, and taskSettlement/thread.Progress), never
// blocks or rolls back Postgres task transitions, and converges idempotently
// across multiple replicas.
type threadSettler struct {
	bus           thread.ThreadBus
	tasks         threadEntityReader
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
	pending  map[thread.Room]thread.State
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
		pending:       make(map[thread.Room]thread.State),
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
// (scope, threadID) while a settlement is already queued or in flight.
func (s *threadSettler) Trigger(scope tenancy.Scope, threadID id.ThreadID, state thread.State) {
	if s == nil {
		return
	}
	room := thread.Room{Scope: scope, ThreadID: threadID}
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
			"thread_id", string(threadID))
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
			if err := s.SettleNow(runCtx, current.room.Scope, current.room.ThreadID, current.state); err != nil && s.ctx.Err() == nil {
				s.logger.Warn("thread room settlement failed",
					"tenant_id", string(current.room.Scope.TenantID),
					"project_id", string(current.room.Scope.ProjectID),
					"thread_id", string(current.room.ThreadID),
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
// one deterministic summary message in thread_messages, broadcasts the final
// settled decision frame, and purges the live room. It is idempotent across
// retries and concurrent replicas.
func (s *threadSettler) SettleNow(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID, state thread.State) error {
	if s == nil {
		return fault.New(fault.InternalFailure, "thread settler is nil")
	}
	room := thread.Room{Scope: scope, ThreadID: threadID}
	if err := room.Validate(); err != nil {
		return err
	}

	// 1. Read authoritative task state from durable store.
	taskView, err := s.tasks.Get(ctx, scope, threadID)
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

	// Check whether this lifecycle version has already been archived, either on
	// the threads.thread_archive_refs column (0011+) or via a legacy synthetic
	// thread_messages row, so duplicate settlement triggers never re-read an
	// already-purged live room and publish a bogus empty decision frame.
	if hasArchiveStage(taskView.ThreadArchiveRefs, taskView.LifecycleVersion) {
		s.purgeBestEffort(ctx, room)
		return nil
	}
	archiveMsgID := threadArchiveMessageID(scope, threadID, taskView.LifecycleVersion)
	if _, readErr := s.store.Read(ctx, scope, "thread_messages", archiveMsgID); readErr == nil {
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
			"thread_id", string(threadID),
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

	// 5. Persist archive refs directly on the task row's thread_archive_refs
	// column (idempotent by lifecycle_version; never writes a synthetic
	// thread_messages row).
	summaryBody := fmt.Sprintf("Thread room archived on task %s (%d frames).", resolvedState, len(sorted))
	if err := s.recordArchiveRefs(ctx, scope, taskView, archiveRefs); err != nil {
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

func hasArchiveStage(stages []thread.ThreadArchiveStage, lifecycleVersion uint64) bool {
	for _, stage := range stages {
		if stage.LifecycleVersion == lifecycleVersion && len(stage.Refs) > 0 {
			return true
		}
	}
	return false
}

func (s *threadSettler) recordArchiveRefs(
	ctx context.Context,
	scope tenancy.Scope,
	taskView thread.Thread,
	archiveRefs []string,
) error {
	if hasArchiveStage(taskView.ThreadArchiveRefs, taskView.LifecycleVersion) {
		return nil
	}

	const maxAttempts = 3
	current := taskView
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if hasArchiveStage(current.ThreadArchiveRefs, taskView.LifecycleVersion) {
			return nil
		}
		updated := make([]thread.ThreadArchiveStage, 0, len(current.ThreadArchiveRefs)+1)
		updated = append(updated, current.ThreadArchiveRefs...)
		updated = append(updated, thread.ThreadArchiveStage{
			LifecycleVersion: taskView.LifecycleVersion,
			Refs:             append([]string(nil), archiveRefs...),
		})
		sort.Slice(updated, func(i, j int) bool {
			return updated[i].LifecycleVersion < updated[j].LifecycleVersion
		})
		encoded, err := json.Marshal(updated)
		if err != nil {
			return fault.Wrap(fault.InternalFailure, "failed to encode thread archive refs", err)
		}

		expect := map[string]any{}
		if current.LifecycleVersion > 0 {
			expect["lifecycle_version"] = int64(current.LifecycleVersion)
		}
		if current.ContentVersion > 0 {
			expect["content_version"] = int64(current.ContentVersion)
		}
		values := map[string]any{
			"thread_archive_refs": encoded,
		}
		lock := store.Lock{
			Table: "threads",
			IDs:   []string{string(current.ID)},
		}
		write := store.Write{
			Table:  "threads",
			ID:     string(current.ID),
			Values: values,
		}
		if len(expect) > 0 {
			lock.Expect = expect
			write.Expect = expect
		}
		_, execErr := s.store.Execute(ctx, scope, store.Unit{
			Locks:  []store.Lock{lock},
			Writes: []store.Write{write},
		})
		if execErr == nil {
			return nil
		}
		if class, ok := fault.ClassOf(execErr); !ok || class != fault.VersionConflict {
			return execErr
		}
		refreshed, getErr := s.tasks.Get(ctx, scope, taskView.ID)
		if getErr != nil {
			return getErr
		}
		if hasArchiveStage(refreshed.ThreadArchiveRefs, taskView.LifecycleVersion) {
			return nil
		}
		current = refreshed
	}
	return fault.New(fault.VersionConflict, "failed to record thread archive refs after retries")
}

func (s *threadSettler) publishSettledDecision(
	ctx context.Context,
	room thread.Room,
	lifecycleVersion uint64,
	state thread.State,
	now time.Time,
	body string,
	refs []string,
) {
	frame := thread.Frame{
		ID:     settledDecisionFrameID(room.ThreadID, lifecycleVersion),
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
			"thread_id", string(room.ThreadID),
			"error", err)
	}
}

func (s *threadSettler) purgeBestEffort(ctx context.Context, room thread.Room) {
	if err := s.bus.Purge(ctx, room); err != nil {
		s.logger.Warn("thread room purge failed",
			"tenant_id", string(room.Scope.TenantID),
			"project_id", string(room.Scope.ProjectID),
			"thread_id", string(room.ThreadID),
			"error", err)
	}
}

func threadArchiveMessageIDPrefix(scope tenancy.Scope, threadID id.ThreadID) string {
	hasher := sha256.New()
	hasher.Write([]byte("task-message:thread-archive:"))
	hasher.Write([]byte(scope.TenantID))
	hasher.Write([]byte{0})
	hasher.Write([]byte(scope.ProjectID))
	hasher.Write([]byte{0})
	hasher.Write([]byte(threadID))
	sum := hasher.Sum(nil)
	return "tmsg-thread-archive-" + hex.EncodeToString(sum[:12]) + "-v"
}

func threadArchiveMessageID(scope tenancy.Scope, threadID id.ThreadID, lifecycleVersion uint64) string {
	return threadArchiveMessageIDPrefix(scope, threadID) + strconv.FormatUint(lifecycleVersion, 10)
}

func settledDecisionFrameID(threadID id.ThreadID, lifecycleVersion uint64) string {
	candidate := fmt.Sprintf("settled-%s-v%d", threadID, lifecycleVersion)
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
