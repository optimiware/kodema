package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/optimiware/kodema/api"
)

const (
	// DefaultThreadMemoryBudgetBytes is the default UTF-8 byte budget for
	// bounded room working-memory replay injected into a harness turn prompt.
	DefaultThreadMemoryBudgetBytes = 32 << 10

	// DefaultDeltaFlushInterval is the default coalescing interval for
	// ephemeral live delta frames emitted during a harness turn.
	DefaultDeltaFlushInterval = 250 * time.Millisecond

	// MaxDeltaChunkBytes caps one ephemeral live delta body safely below
	// api.ThreadMaxLiveBytes (8 KiB) to leave headroom for JSON envelope and
	// metadata overhead.
	MaxDeltaChunkBytes = 6 << 10

	// MaxActivityBodyBytes caps one ephemeral live activity body preview at
	// 2 KiB, safely below api.ThreadMaxLiveBytes (8 KiB).
	MaxActivityBodyBytes = 2 << 10

	threadMemoryHeader         = "## Live Thread Room Context\n\n"
	threadBodyTruncatedSuffix  = "\n... [truncated]"
	threadMemoryEllipsisSuffix = "..."
)

// ControlIntent classifies a mid-turn control directive carried on a prompt
// frame in a live task thread room.
type ControlIntent string

const (
	IntentNone  ControlIntent = ""
	IntentSteer ControlIntent = "steer"
	IntentPause ControlIntent = "pause"
)

// FrameAddressesService reports whether frame explicitly addresses serviceID
// either through frame.Mentions (matching serviceID, "service/"+serviceID,
// "@"+serviceID, or "@service/"+serviceID) or through an @<serviceID> token in
// frame.Body respecting identifier boundaries.
func FrameAddressesService(frame api.ThreadFrame, serviceID string) bool {
	id := normalizeServiceID(serviceID)
	if id == "" {
		return false
	}
	serviceRef := "service/" + id
	atID := "@" + id
	atServiceRef := "@" + serviceRef
	for _, mention := range frame.Mentions {
		trimmed := strings.TrimSpace(mention)
		if trimmed == id || trimmed == serviceRef || trimmed == atID || trimmed == atServiceRef {
			return true
		}
	}
	return bodyMentionsToken(frame.Body, atID) || bodyMentionsToken(frame.Body, atServiceRef)
}

// ShouldIncludeInMemory reports whether frame belongs to the shared durable
// room working memory replayed when a harness agent starts a governed turn.
//
// Explicit trigger model: idle harnesses never wake or execute ungoverned turns
// from arbitrary live thread frames; turns are always triggered by an admitted
// Kodema execution/request action in the service inbox, and live thread frames
// only supply working memory and mid-turn control intents (/steer, /pause).
func ShouldIncludeInMemory(frame api.ThreadFrame) bool {
	return api.ValidThreadKind(frame.Kind)
}

// ClassifyControlIntent inspects a frame for a server-authorized control
// directive targeted specifically at serviceID.
//
// Security invariant: untrusted meta.intent, author prefixes, body text, quoted
// commands, and mentions are NEVER control authorization. Only server-emitted
// system control projections (author=="system", meta.system_event=="turn.control",
// explicit meta.control_target=="service/<serviceID>", and non-empty
// meta.control_turn_id) are recognized. All untrusted, untargeted, ambiguous,
// or non-system frames return IntentNone.
func ClassifyControlIntent(frame api.ThreadFrame, serviceID string) (ControlIntent, string) {
	return ClassifyControlIntentForTurn(frame, serviceID, "")
}

// ClassifyControlIntentForTurn behaves like ClassifyControlIntent and, when
// expectedTurnID is non-empty, additionally requires meta.control_turn_id to
// match expectedTurnID so stale directives targeting another turn are ignored.
func ClassifyControlIntentForTurn(frame api.ThreadFrame, serviceID, expectedTurnID string) (ControlIntent, string) {
	id := normalizeServiceID(serviceID)
	if id == "" || isSelfAuthoredFrame(frame, id) {
		return IntentNone, ""
	}
	if strings.TrimSpace(frame.Author) != "system" {
		return IntentNone, ""
	}
	if strings.TrimSpace(frame.Meta["system_event"]) != "turn.control" {
		return IntentNone, ""
	}
	if strings.TrimSpace(frame.Meta["control_target"]) != "service/"+id {
		return IntentNone, ""
	}
	controlTurnID := strings.TrimSpace(frame.Meta["control_turn_id"])
	if controlTurnID == "" {
		return IntentNone, ""
	}
	if expected := strings.TrimSpace(expectedTurnID); expected != "" && controlTurnID != expected {
		return IntentNone, ""
	}
	switch strings.ToLower(strings.TrimSpace(frame.Meta["intent"])) {
	case string(IntentSteer):
		return IntentSteer, strings.TrimSpace(frame.Body)
	case string(IntentPause):
		return IntentPause, strings.TrimSpace(frame.Body)
	default:
		return IntentNone, ""
	}
}

// BuildThreadMemoryContext formats recent durable room frames (expected sorted
// by Seq ascending) into a bounded markdown section keeping the most recent
// frames that fit within budgetBytes (defaulting to
// DefaultThreadMemoryBudgetBytes when budgetBytes <= 0). Oversized individual
// bodies are truncated cleanly on UTF-8 rune boundaries. Returns "" when no
// frames have renderable content.
func BuildThreadMemoryContext(frames []api.ThreadFrame, budgetBytes int) string {
	if budgetBytes <= 0 {
		budgetBytes = DefaultThreadMemoryBudgetBytes
	}
	if len(frames) == 0 {
		return ""
	}

	remaining := budgetBytes - len(threadMemoryHeader)
	if remaining <= 0 {
		for i := len(frames) - 1; i >= 0; i-- {
			if !ShouldIncludeInMemory(frames[i]) {
				continue
			}
			prefix, body, highlights, ok := prepareMemoryFrame(frames[i])
			if !ok {
				continue
			}
			full := threadMemoryHeader + joinMemoryEntry(prefix, body, highlights)
			return truncateUTF8(full, budgetBytes)
		}
		return ""
	}

	selected := make([]string, 0, len(frames))
	for i := len(frames) - 1; i >= 0; i-- {
		frame := frames[i]
		if !ShouldIncludeInMemory(frame) {
			continue
		}
		prefix, body, highlights, ok := prepareMemoryFrame(frame)
		if !ok {
			continue
		}
		entry := joinMemoryEntry(prefix, body, highlights)
		sepCost := 0
		if len(selected) > 0 {
			sepCost = 1 // "\n"
		}
		if len(entry)+sepCost <= remaining {
			selected = append(selected, entry)
			remaining -= len(entry) + sepCost
			continue
		}
		if len(selected) == 0 {
			selected = append(selected, fitSingleMemoryEntry(prefix, body, highlights, remaining))
		}
		break
	}

	if len(selected) == 0 {
		return ""
	}

	slices.Reverse(selected)
	var b strings.Builder
	b.Grow(budgetBytes)
	b.WriteString(threadMemoryHeader)
	for i, entry := range selected {
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(entry)
	}
	return b.String()
}

// DeltaPublishFunc publishes one ephemeral live thread frame.
type DeltaPublishFunc func(ctx context.Context, req api.ThreadPublishRequest) error

// DeltaCoalescerConfig configures a DeltaCoalescer.
type DeltaCoalescerConfig struct {
	Publish       DeltaPublishFunc
	FlushInterval time.Duration
	MaxChunkBytes int
	Meta          map[string]string
	// BaseContext bounds background timer/threshold flushes. Defaults to
	// context.Background() when nil.
	BaseContext context.Context
}

// DeltaCoalescer buffers streamed token and progress text from Driver.RunTurn
// callbacks, coalesces bursts on a timer or size threshold, redacts secrets,
// splits oversized chunks cleanly on UTF-8 boundaries, and publishes ephemeral
// live delta frames via the configured callback.
type DeltaCoalescer struct {
	publish       DeltaPublishFunc
	flushInterval time.Duration
	maxChunkBytes int
	meta          map[string]string
	loopCtx       context.Context
	loopCancel    context.CancelFunc

	mu       sync.Mutex
	buf      strings.Builder
	closed   bool
	pubMu    sync.Mutex
	flushNow chan struct{}
	stopCh   chan struct{}
	done     chan struct{}
}

// NewDeltaCoalescer constructs and starts a DeltaCoalescer. Callers must call
// Close when the turn completes to flush remaining buffered text and stop the
// background timer goroutine.
func NewDeltaCoalescer(cfg DeltaCoalescerConfig) *DeltaCoalescer {
	interval := cfg.FlushInterval
	if interval <= 0 {
		interval = DefaultDeltaFlushInterval
	}
	maxChunk := cfg.MaxChunkBytes
	if maxChunk <= 0 || maxChunk > MaxDeltaChunkBytes {
		maxChunk = MaxDeltaChunkBytes
	}
	baseCtx := cfg.BaseContext
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	loopCtx, loopCancel := context.WithCancel(baseCtx)

	c := &DeltaCoalescer{
		publish:       cfg.Publish,
		flushInterval: interval,
		maxChunkBytes: maxChunk,
		meta:          redactThreadMeta(cfg.Meta),
		loopCtx:       loopCtx,
		loopCancel:    loopCancel,
		flushNow:      make(chan struct{}, 1),
		stopCh:        make(chan struct{}),
		done:          make(chan struct{}),
	}
	if c.publish == nil {
		loopCancel()
		close(c.done)
		return c
	}
	go c.loop()
	return c
}

// Push appends text to the coalescing buffer without blocking on network I/O.
// If the buffer reaches the configured chunk threshold, a background flush is
// signaled asynchronously.
func (c *DeltaCoalescer) Push(text string) {
	if c == nil || c.publish == nil || text == "" {
		return
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.buf.WriteString(text)
	shouldSignal := c.buf.Len() >= c.maxChunkBytes
	c.mu.Unlock()

	if shouldSignal {
		select {
		case c.flushNow <- struct{}{}:
		default:
		}
	}
}

// Flush immediately drains any buffered text, redacts secrets, and publishes
// one or more ephemeral live delta frames using ctx.
func (c *DeltaCoalescer) Flush(ctx context.Context) error {
	if c == nil || c.publish == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return c.drainAndPublish(ctx)
}

// Close stops the background timer goroutine, waits for any in-flight publish
// to finish (cancelling it if ctx expires so Close never stalls indefinitely),
// and flushes any remaining buffered text once using ctx. Repeated calls to
// Close are safe no-ops.
func (c *DeltaCoalescer) Close(ctx context.Context) error {
	if c == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	c.mu.Lock()
	alreadyClosed := c.closed
	c.closed = true
	c.mu.Unlock()

	if !alreadyClosed {
		close(c.stopCh)
	}
	select {
	case <-c.done:
	case <-ctx.Done():
		c.loopCancel()
		<-c.done
	}
	c.loopCancel()
	if alreadyClosed || c.publish == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return c.drainAndPublish(ctx)
}

func (c *DeltaCoalescer) loop() {
	defer close(c.done)
	ticker := time.NewTicker(c.flushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.stopCh:
			return
		case <-c.loopCtx.Done():
			return
		case <-ticker.C:
			_ = c.drainAndPublish(c.loopCtx)
		case <-c.flushNow:
			_ = c.drainAndPublish(c.loopCtx)
		}
	}
}

func (c *DeltaCoalescer) drainAndPublish(ctx context.Context) error {
	c.pubMu.Lock()
	defer c.pubMu.Unlock()

	c.mu.Lock()
	if c.buf.Len() == 0 {
		c.mu.Unlock()
		return nil
	}
	raw := c.buf.String()
	c.buf.Reset()
	c.mu.Unlock()

	redacted := RedactSecrets(sanitizeThreadText(raw))
	if redacted == "" {
		return nil
	}

	chunks := splitDeltaChunks(redacted, c.maxChunkBytes, c.meta)
	var firstErr error
	for _, chunk := range chunks {
		req := api.ThreadPublishRequest{
			Kind: api.ThreadLiveKindDelta,
			Body: chunk,
			Meta: cloneStringMap(c.meta),
		}
		if err := c.publish(ctx, req); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			if ctx.Err() != nil {
				break
			}
		}
	}
	return firstErr
}

// ActivityFrameInput carries the structured live activity fields emitted for
// tool calls, tool results, progress milestones, and stream errors during a
// harness turn.
type ActivityFrameInput struct {
	ExecutionID string
	ActionID    string
	Mode        Mode
	Phase       string
	Tool        string
	ToolID      string
	Status      string
	Seq         int
	Detail      string
}

// BuildActivityRequest constructs a secret-redacted, bounded, wire-valid
// ephemeral live activity publish request for a harness turn.
func BuildActivityRequest(in ActivityFrameInput) api.ThreadPublishRequest {
	meta := make(map[string]string, 8)
	if v := sanitizeMetaText(in.ExecutionID); v != "" {
		meta["execution_id"] = v
	}
	if v := sanitizeMetaText(in.ActionID); v != "" {
		meta["action_id"] = v
	}
	if v := sanitizeMetaText(string(in.Mode)); v != "" {
		meta["mode"] = v
	}
	if v := sanitizeMetaText(in.Phase); v != "" {
		meta["phase"] = v
	}
	if v := sanitizeMetaText(in.Tool); v != "" {
		meta["tool"] = v
	}
	if v := sanitizeMetaText(in.ToolID); v != "" {
		meta["tool_id"] = v
	}
	if v := sanitizeMetaText(in.Status); v != "" {
		meta["status"] = v
	}
	if in.Seq > 0 {
		meta["seq"] = strconv.Itoa(in.Seq)
	}

	redactedBody := strings.TrimSpace(RedactSecrets(sanitizeThreadText(in.Detail)))
	boundedBody := truncateUTF8WithEllipsis(redactedBody, MaxActivityBodyBytes, threadMemoryEllipsisSuffix)

	req := api.ThreadPublishRequest{
		Kind: api.ThreadLiveKindActivity,
		Body: boundedBody,
		Meta: redactThreadMeta(meta),
	}
	return fitLiveRequestFrameLimit(req)
}

// BuildPresenceRequest constructs a redacted, wire-valid ephemeral presence
// publish request for a harness turn.
func BuildPresenceRequest(status string, executionID, mode string) api.ThreadPublishRequest {
	meta := make(map[string]string, 3)
	if v := strings.TrimSpace(status); v != "" {
		meta["status"] = v
	}
	if v := strings.TrimSpace(executionID); v != "" {
		meta["execution_id"] = v
	}
	if v := strings.TrimSpace(mode); v != "" {
		meta["mode"] = v
	}
	return api.ThreadPublishRequest{
		Kind: api.ThreadLiveKindPresence,
		Meta: redactThreadMeta(meta),
	}
}

// BuildDiffRequest constructs a redacted, wire-valid durable diff frame publish
// request summarizing committed branch changes and diff stats.
func BuildDiffRequest(branch, baseCommit, headCommit string, files, added, deleted int, frameID string) api.ThreadPublishRequest {
	branch = sanitizeMetaText(branch)
	baseCommit = sanitizeMetaText(baseCommit)
	headCommit = sanitizeMetaText(headCommit)
	if files < 0 {
		files = 0
	}
	if added < 0 {
		added = 0
	}
	if deleted < 0 {
		deleted = 0
	}

	meta := make(map[string]string, 6)
	if branch != "" {
		meta["branch"] = branch
	}
	if baseCommit != "" {
		meta["base"] = baseCommit
	}
	if headCommit != "" {
		meta["head"] = headCommit
	}
	meta["files"] = strconv.Itoa(files)
	meta["added"] = strconv.Itoa(added)
	meta["deleted"] = strconv.Itoa(deleted)

	var refs []string
	if headCommit != "" {
		refs = []string{truncateUTF8("commit://"+headCommit, api.ThreadMaxRefBytes)}
	}

	fileLabel := "files"
	if files == 1 {
		fileLabel = "file"
	}
	shortHead := shortCommitSHA(headCommit)
	var body string
	switch {
	case branch != "" && shortHead != "":
		body = fmt.Sprintf("Updated %s (%s): %d %s changed (+%d/-%d)", branch, shortHead, files, fileLabel, added, deleted)
	case shortHead != "":
		body = fmt.Sprintf("Committed %s: %d %s changed (+%d/-%d)", shortHead, files, fileLabel, added, deleted)
	case branch != "":
		body = fmt.Sprintf("Updated %s: %d %s changed (+%d/-%d)", branch, files, fileLabel, added, deleted)
	default:
		body = fmt.Sprintf("%d %s changed (+%d/-%d)", files, fileLabel, added, deleted)
	}
	body = truncateUTF8WithEllipsis(RedactSecrets(sanitizeThreadText(body)), api.ThreadMaxBodyBytes, threadBodyTruncatedSuffix)

	req := api.ThreadPublishRequest{
		ID:   sanitizeFrameID(frameID),
		Kind: api.ThreadKindDiff,
		Body: body,
		Refs: refs,
		Meta: redactThreadMeta(meta),
	}
	return fitDurableRequestFrameLimit(req)
}

// AgentTurnStats carries optional execution correlation and turn telemetry
// attached to durable agent thread frame metadata.
type AgentTurnStats struct {
	ExecutionID  string
	DurationMs   int64
	ToolCount    int
	CommandCount int
}

// BuildAgentRequest constructs a redacted, bounded, wire-valid durable agent
// frame publish request. Canonical KV keys ("kv:sha256:...") are converted to
// thread KV URIs ("kv://sha256:...") via api.KVURIForKey.
func BuildAgentRequest(body string, transcriptKVKey string, mode Mode, sessionID string, frameID string, stats ...AgentTurnStats) api.ThreadPublishRequest {
	redactedBody := RedactSecrets(sanitizeThreadText(body))
	boundedBody := truncateUTF8WithEllipsis(redactedBody, api.ThreadMaxBodyBytes, threadBodyTruncatedSuffix)

	var refs []string
	if key := strings.TrimSpace(transcriptKVKey); key != "" {
		if uri, ok := api.KVURIForKey(key); ok {
			refs = append(refs, uri)
		} else if canonical, ok := api.KVKeyFromURI(key); ok {
			if uri, ok := api.KVURIForKey(canonical); ok {
				refs = append(refs, uri)
			}
		}
	}

	meta := make(map[string]string, 6)
	if m := strings.TrimSpace(string(mode)); m != "" {
		meta["mode"] = m
	}
	if sid := strings.TrimSpace(sessionID); sid != "" {
		meta["session_id"] = sid
	}
	if len(stats) > 0 {
		st := stats[0]
		if execID := sanitizeMetaText(st.ExecutionID); execID != "" {
			meta["execution_id"] = execID
		}
		meta["duration_ms"] = strconv.FormatInt(max(int64(0), st.DurationMs), 10)
		meta["tool_count"] = strconv.Itoa(max(0, st.ToolCount))
		meta["command_count"] = strconv.Itoa(max(0, st.CommandCount))
	}

	req := api.ThreadPublishRequest{
		ID:   sanitizeFrameID(frameID),
		Kind: api.ThreadKindAgent,
		Body: boundedBody,
		Refs: refs,
		Meta: redactThreadMeta(meta),
	}
	return fitDurableRequestFrameLimit(req)
}

func normalizeServiceID(serviceID string) string {
	id := strings.TrimSpace(serviceID)
	id = strings.TrimPrefix(id, "@")
	id = strings.TrimPrefix(id, "service/")
	return id
}

func isSelfAuthoredFrame(frame api.ThreadFrame, normalizedServiceID string) bool {
	if normalizedServiceID == "" {
		return false
	}
	return strings.TrimSpace(frame.Author) == "service/"+normalizedServiceID
}

func bodyMentionsToken(body, token string) bool {
	if body == "" || token == "" {
		return false
	}
	for offset := 0; offset < len(body); {
		rel := strings.Index(body[offset:], token)
		if rel < 0 {
			return false
		}
		idx := offset + rel
		end := idx + len(token)

		leftOK := idx == 0
		if !leftOK {
			prev, _ := utf8.DecodeLastRuneInString(body[:idx])
			leftOK = isMentionBoundaryRune(prev) && prev != '@'
		}
		rightOK := end == len(body)
		if !rightOK {
			next, _ := utf8.DecodeRuneInString(body[end:])
			rightOK = isMentionBoundaryRune(next)
		}
		if leftOK && rightOK {
			return true
		}
		offset = idx + 1
	}
	return false
}

func isMentionBoundaryRune(r rune) bool {
	return !(unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '-' || r == '/')
}

func prepareMemoryFrame(frame api.ThreadFrame) (prefix, body, highlights string, ok bool) {
	author := strings.TrimSpace(RedactSecrets(sanitizeThreadText(frame.Author)))
	if author == "" {
		author = "unknown"
	}
	prefix = fmt.Sprintf("[seq #%d] %s (%s): ", frame.Seq, frame.Kind, author)
	body = strings.TrimSpace(RedactSecrets(sanitizeThreadText(frame.Body)))
	highlights = formatMemoryHighlights(frame.Refs, frame.Meta)
	if body == "" && highlights == "" {
		return "", "", "", false
	}
	return prefix, body, highlights, true
}

func formatMemoryHighlights(refs []string, meta map[string]string) string {
	var parts []string
	if len(meta) > 0 {
		keys := make([]string, 0, len(meta))
		for k := range meta {
			if strings.TrimSpace(k) != "" {
				keys = append(keys, k)
			}
		}
		slices.Sort(keys)
		var metaItems []string
		for _, k := range keys {
			v := strings.TrimSpace(RedactSecrets(sanitizeThreadText(meta[k])))
			if v == "" {
				continue
			}
			metaItems = append(metaItems, fmt.Sprintf("%s=%s", sanitizeThreadText(k), v))
		}
		if len(metaItems) > 0 {
			parts = append(parts, "meta: "+strings.Join(metaItems, ", "))
		}
	}
	if len(refs) > 0 {
		var cleanRefs []string
		for _, r := range refs {
			clean := strings.TrimSpace(RedactSecrets(sanitizeThreadText(r)))
			if clean != "" {
				cleanRefs = append(cleanRefs, clean)
			}
		}
		if len(cleanRefs) > 0 {
			parts = append(parts, "refs: "+strings.Join(cleanRefs, ", "))
		}
	}
	if len(parts) == 0 {
		return ""
	}
	return "[" + strings.Join(parts, " | ") + "]"
}

func joinMemoryEntry(prefix, body, highlights string) string {
	switch {
	case body != "" && highlights != "":
		return prefix + body + " " + highlights
	case body != "":
		return prefix + body
	default:
		return prefix + highlights
	}
}

func fitSingleMemoryEntry(prefix, body, highlights string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if body != "" {
		suffix := ""
		if highlights != "" && len(prefix)+1+len(highlights)+len(threadMemoryEllipsisSuffix)+1 <= maxBytes {
			suffix = " " + highlights
		}
		avail := maxBytes - len(prefix) - len(suffix)
		if avail > 0 {
			return prefix + truncateUTF8WithEllipsis(body, avail, threadMemoryEllipsisSuffix) + suffix
		}
	}
	return truncateUTF8WithEllipsis(joinMemoryEntry(prefix, body, highlights), maxBytes, threadMemoryEllipsisSuffix)
}

func splitDeltaChunks(text string, maxChunkBytes int, meta map[string]string) []string {
	if text == "" {
		return nil
	}
	if maxChunkBytes <= 0 {
		maxChunkBytes = MaxDeltaChunkBytes
	}
	var chunks []string
	rest := text
	for len(rest) > 0 {
		chunk := takeUTF8PrefixAtLeastOneRune(rest, maxChunkBytes)
		chunk = fitLiveChunkJSONLimit(chunk, meta)
		if chunk == "" {
			break
		}
		chunks = append(chunks, chunk)
		rest = rest[len(chunk):]
	}
	return chunks
}

func fitLiveChunkJSONLimit(chunk string, meta map[string]string) string {
	for len(chunk) > 0 {
		encoded, err := json.Marshal(api.ThreadPublishRequest{
			Kind: api.ThreadLiveKindDelta,
			Body: chunk,
			Meta: meta,
		})
		if err == nil && len(encoded) <= api.ThreadMaxLiveBytes {
			return chunk
		}
		nextLen := len(chunk) / 2
		if nextLen <= 0 {
			return ""
		}
		shrunk := truncateUTF8(chunk, nextLen)
		if len(shrunk) >= len(chunk) {
			_, lastSize := utf8.DecodeLastRuneInString(chunk)
			if lastSize <= 0 || lastSize >= len(chunk) {
				return ""
			}
			shrunk = chunk[:len(chunk)-lastSize]
		}
		chunk = shrunk
	}
	return ""
}

func fitLiveRequestFrameLimit(req api.ThreadPublishRequest) api.ThreadPublishRequest {
	for len(req.Body) > 0 {
		encoded, err := json.Marshal(req)
		if err == nil && len(encoded) <= api.ThreadMaxLiveBytes {
			return req
		}
		nextLen := len(req.Body) / 2
		if err == nil {
			excess := len(encoded) - api.ThreadMaxLiveBytes
			if excess > 0 && excess < len(req.Body) {
				nextLen = len(req.Body) - excess
			}
		}
		if nextLen >= len(req.Body) {
			nextLen = len(req.Body) - 1
		}
		if nextLen <= 0 {
			req.Body = ""
			break
		}
		shrunk := truncateUTF8WithEllipsis(req.Body, nextLen, threadMemoryEllipsisSuffix)
		if len(shrunk) >= len(req.Body) {
			shrunk = truncateUTF8(req.Body, len(req.Body)-1)
		}
		req.Body = shrunk
	}
	for len(req.Meta) > 0 {
		encoded, err := json.Marshal(req)
		if err == nil && len(encoded) <= api.ThreadMaxLiveBytes {
			return req
		}
		var longestKey string
		longestLen := 0
		for k, v := range req.Meta {
			if len(v) > longestLen || (len(v) == longestLen && k < longestKey) {
				longestKey = k
				longestLen = len(v)
			}
		}
		if longestLen == 0 {
			break
		}
		shrunk := truncateUTF8(req.Meta[longestKey], longestLen/2)
		if len(shrunk) >= longestLen {
			shrunk = ""
		}
		if shrunk == "" {
			delete(req.Meta, longestKey)
		} else {
			req.Meta[longestKey] = shrunk
		}
	}
	if len(req.Meta) == 0 {
		req.Meta = nil
	}
	return req
}

func fitDurableRequestFrameLimit(req api.ThreadPublishRequest) api.ThreadPublishRequest {
	for len(req.Body) > 0 {
		encoded, err := json.Marshal(req)
		if err == nil && len(encoded) <= api.ThreadMaxFrameBytes {
			return req
		}
		nextLen := max(0, len(req.Body)-max(1, (len(encoded)-api.ThreadMaxFrameBytes)))
		if nextLen >= len(req.Body) {
			nextLen = len(req.Body) / 2
		}
		req.Body = truncateUTF8WithEllipsis(req.Body, nextLen, threadBodyTruncatedSuffix)
		if nextLen == 0 {
			break
		}
	}
	return req
}

func sanitizeThreadText(s string) string {
	if s == "" {
		return ""
	}
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "\uFFFD")
	}
	if strings.IndexByte(s, 0) >= 0 {
		s = strings.ReplaceAll(s, "\x00", "")
	}
	return s
}

func sanitizeMetaText(s string) string {
	return truncateUTF8(strings.TrimSpace(RedactSecrets(sanitizeThreadText(s))), api.ThreadMaxMetaValueBytes)
}

func sanitizeFrameID(frameID string) string {
	cleaned := strings.TrimSpace(RedactSecrets(sanitizeThreadText(frameID)))
	if cleaned == "" {
		return ""
	}
	cleaned = truncateUTF8(cleaned, api.ThreadMaxIDBytes)
	var b strings.Builder
	b.Grow(len(cleaned))
	for i := 0; i < len(cleaned); i++ {
		ch := cleaned[i]
		if ch > 0x20 && ch < 0x7f {
			b.WriteByte(ch)
		}
	}
	return b.String()
}

func redactThreadMeta(meta map[string]string) map[string]string {
	if len(meta) == 0 {
		return nil
	}
	keys := make([]string, 0, len(meta))
	for k := range meta {
		cleanKey := truncateUTF8(strings.TrimSpace(sanitizeThreadText(k)), api.ThreadMaxMetaKeyBytes)
		if cleanKey == "" {
			continue
		}
		keys = append(keys, k)
	}
	if len(keys) == 0 {
		return nil
	}
	slices.Sort(keys)
	out := make(map[string]string, min(len(keys), api.ThreadMaxMetaEntries))
	for _, k := range keys {
		if len(out) >= api.ThreadMaxMetaEntries {
			break
		}
		cleanKey := truncateUTF8(strings.TrimSpace(sanitizeThreadText(k)), api.ThreadMaxMetaKeyBytes)
		if cleanKey == "" {
			continue
		}
		cleanVal := truncateUTF8(RedactSecrets(sanitizeThreadText(meta[k])), api.ThreadMaxMetaValueBytes)
		out[cleanKey] = cleanVal
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func cloneStringMap(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	return maps.Clone(m)
}

func shortCommitSHA(sha string) string {
	if len(sha) > 12 {
		return sha[:12]
	}
	return sha
}

func truncateUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	limit := maxBytes
	for limit > 0 && !utf8.RuneStart(s[limit]) {
		limit--
	}
	return s[:limit]
}

func truncateUTF8WithEllipsis(s string, maxBytes int, suffix string) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	if suffix == "" || maxBytes <= len(suffix) {
		return truncateUTF8(s, maxBytes)
	}
	return truncateUTF8(s, maxBytes-len(suffix)) + suffix
}

func takeUTF8PrefixAtLeastOneRune(s string, maxBytes int) string {
	if s == "" {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	prefix := truncateUTF8(s, maxBytes)
	if prefix != "" {
		return prefix
	}
	_, size := utf8.DecodeRuneInString(s)
	if size <= 0 {
		return ""
	}
	return s[:size]
}
