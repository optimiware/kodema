package api

import (
	"encoding/json"
	"strings"
	"time"
	"unicode/utf8"
)

// Thread room bounds and protocol limits.
const (
	// ThreadMaxBodyBytes bounds one thread frame or live frame body (48 KiB).
	ThreadMaxBodyBytes = 48 << 10
	// ThreadMaxFrameBytes bounds one serialized durable thread frame (64 KiB).
	ThreadMaxFrameBytes = 64 << 10
	// ThreadMaxLiveBytes bounds one serialized ephemeral live frame (8 KiB).
	ThreadMaxLiveBytes = 8 << 10
	// ThreadMaxMentions bounds the mentions list on a durable thread frame.
	ThreadMaxMentions = 16
	// ThreadMaxRefs bounds the refs list on a durable thread frame.
	ThreadMaxRefs = 16
	// ThreadMaxMetaEntries bounds the metadata map on a thread or live frame.
	ThreadMaxMetaEntries = 16
	// ThreadMaxMetaKeyBytes bounds one metadata key in bytes.
	ThreadMaxMetaKeyBytes = 64
	// ThreadMaxMetaValueBytes bounds one metadata value in bytes.
	ThreadMaxMetaValueBytes = 512
	// ThreadMaxAuthorBytes bounds one thread frame author string in bytes.
	ThreadMaxAuthorBytes = 256
	// ThreadMaxIDBytes bounds one thread frame identifier in bytes.
	ThreadMaxIDBytes = 128
	// ThreadMaxMentionBytes bounds one mention entry in bytes.
	ThreadMaxMentionBytes = 256
	// ThreadMaxRefBytes bounds one reference entry in bytes.
	ThreadMaxRefBytes = 512
)

// Durable thread room frame kinds.
const (
	ThreadKindChat     = "chat"
	ThreadKindPrompt   = "prompt"
	ThreadKindAgent    = "agent"
	ThreadKindDiff     = "diff"
	ThreadKindCI       = "ci"
	ThreadKindDecision = "decision"
)

// Ephemeral live thread frame kinds.
const (
	ThreadLiveKindDelta    = "delta"
	ThreadLiveKindPresence = "presence"
	ThreadLiveKindActivity = "activity"
)

// Server-Sent Events (SSE) event names emitted by the task thread stream.
const (
	ThreadSSEEventFrame        = "frame"
	ThreadSSEEventLive         = "live"
	ThreadSSEEventCaughtUp     = "caught_up"
	ThreadSSEEventSettled      = "settled"
	ThreadSSEEventLiveOverflow = "live_overflow"
)

// Content-addressed KV URI and settled archive reference prefixes.
const (
	// ThreadKVURIPrefix is the URI prefix for content-addressed KV references
	// carried in thread frames and archive pointers.
	ThreadKVURIPrefix = "kv://sha256:"
	// ThreadArchiveRefPrefix prefixes a settled thread archive reference on a task.
	ThreadArchiveRefPrefix = "thread-archive:"
)

var threadKinds = [...]string{
	ThreadKindChat,
	ThreadKindPrompt,
	ThreadKindAgent,
	ThreadKindDiff,
	ThreadKindCI,
	ThreadKindDecision,
}

var threadLiveKinds = [...]string{
	ThreadLiveKindDelta,
	ThreadLiveKindPresence,
	ThreadLiveKindActivity,
}

// ValidThreadKind reports whether kind is a declared durable thread frame kind.
func ValidThreadKind(kind string) bool {
	for _, candidate := range threadKinds {
		if kind == candidate {
			return true
		}
	}
	return false
}

// ValidThreadLiveKind reports whether kind is a declared ephemeral live frame kind.
func ValidThreadLiveKind(kind string) bool {
	for _, candidate := range threadLiveKinds {
		if kind == candidate {
			return true
		}
	}
	return false
}

// KVURIForKey converts a canonical KV key ("kv:sha256:<64-lowercase-hex>")
// into its thread URI form ("kv://sha256:<64-lowercase-hex>").
func KVURIForKey(canonicalKey string) (string, bool) {
	if !ValidKVKey(canonicalKey) {
		return "", false
	}
	return ThreadKVURIPrefix + canonicalKey[len(KVKeyPrefix):], true
}

// KVKeyFromURI converts a thread KV URI ("kv://sha256:<64-lowercase-hex>")
// into its canonical KV key ("kv:sha256:<64-lowercase-hex>").
func KVKeyFromURI(uri string) (string, bool) {
	digest, ok := strings.CutPrefix(uri, ThreadKVURIPrefix)
	if !ok {
		return "", false
	}
	candidate := KVKeyPrefix + digest
	if !ValidKVKey(candidate) {
		return "", false
	}
	return candidate, true
}

// Per-agent turn admission outcome statuses returned on durable human frame publish.
const (
	ThreadTurnStatusQueued      = "queued"
	ThreadTurnStatusQueueFull   = "queue_full"
	ThreadTurnStatusDenied      = "denied"
	ThreadTurnStatusUnavailable = "unavailable"
)

// ThreadDeliveryStatus values reported on ThreadPublishResult.
const (
	ThreadDeliveryStatusDelivered = "delivered"
	ThreadDeliveryStatusPending   = "pending"
)

// ThreadTurnOutcome reports the per-target turn admission outcome for one
// mentioned service on a durable human chat/prompt frame.
type ThreadTurnOutcome struct {
	ServiceID string `json:"service_id"`
	TurnID    string `json:"turn_id,omitempty"`
	Status    string `json:"status"` // "queued", "queue_full", "denied", "unavailable"
	Reason    string `json:"reason,omitempty"`
}

// ThreadToolSummary is one compact, redacted tool execution summary attached
// to a turn reply frame (no raw stdout; bounded serialized size <= 8 KiB total).
type ThreadToolSummary struct {
	Name       string `json:"name"`
	Detail     string `json:"detail,omitempty"`
	Status     string `json:"status"`
	DurationMS int64  `json:"duration_ms,omitempty"`
	Count      int    `json:"count,omitempty"`
}

// ThreadFrame is one committed durable frame in a task's live thread room or
// settled KV archive.
type ThreadFrame struct {
	ID            string              `json:"id"`
	Seq           uint64              `json:"seq"`
	TS            time.Time           `json:"ts"`
	Kind          string              `json:"kind"`
	Author        string              `json:"author"`
	Mentions      []string            `json:"mentions,omitempty"`
	Body          string              `json:"body,omitempty"`
	Refs          []string            `json:"refs,omitempty"`
	Meta          map[string]string   `json:"meta,omitempty"`
	ToolSummaries []ThreadToolSummary `json:"tool_summaries,omitempty"`
}

// ThreadLiveFrame is one ephemeral live delta or presence frame delivered on a
// task's thread room without durable JetStream retention.
type ThreadLiveFrame struct {
	TS     time.Time         `json:"ts"`
	Kind   string            `json:"kind"`
	Author string            `json:"author"`
	Body   string            `json:"body,omitempty"`
	Meta   map[string]string `json:"meta,omitempty"`
}

// ThreadPublishRequest is the JSON request payload accepted by
// POST /api/v1/projects/{project}/threads/{thread}/frames (and with
// ?ephemeral=true for live frames).
type ThreadPublishRequest struct {
	ID       string            `json:"id,omitempty"`
	Kind     string            `json:"kind"`
	Mentions []string          `json:"mentions,omitempty"`
	Body     string            `json:"body,omitempty"`
	Refs     []string          `json:"refs,omitempty"`
	Meta     map[string]string `json:"meta,omitempty"`
}

// ThreadPublishResult is the JSON response returned when publishing a durable
// thread frame (ID, Seq or DeliveryStatus="pending", TS, and optional per-agent
// Turns outcomes) or an ephemeral live frame (TS).
type ThreadPublishResult struct {
	ID             string              `json:"id,omitempty"`
	Seq            uint64              `json:"seq,omitempty"`
	TS             time.Time           `json:"ts"`
	DeliveryStatus string              `json:"delivery_status,omitempty"`
	Turns          []ThreadTurnOutcome `json:"turns,omitempty"`
}

// ThreadCaughtUpEvent is the SSE "caught_up" payload signaling that replay has
// reached the live tail of the room.
type ThreadCaughtUpEvent struct {
	LastSeq uint64 `json:"last_seq"`
}

// ThreadSettledEvent is the SSE "settled" payload signaling that the task has
// reached a terminal state and its thread has been archived.
type ThreadSettledEvent struct {
	State      string `json:"state,omitempty"`
	ArchiveRef string `json:"archive_ref,omitempty"`
	LastSeq    uint64 `json:"last_seq,omitempty"`
}

// ThreadLiveOverflowEvent is the SSE "live_overflow" payload reporting dropped
// ephemeral live frames for a slow subscriber.
type ThreadLiveOverflowEvent struct {
	Dropped uint64 `json:"dropped"`
}

// ThreadFramesPath returns the HTTP path for publishing to one task's live thread
// room.
func ThreadFramesPath(projectID, threadID string) (string, error) {
	if !validID(projectID) {
		return "", invalid("project_id is invalid")
	}
	if !validID(threadID) {
		return "", invalid("thread_id is invalid")
	}
	return "/api/v1/projects/" + projectID + "/threads/" + threadID + "/frames", nil
}

// ParseThreadFramesPath matches /api/v1/projects/{project}/threads/{thread}/frames
// and returns the raw non-empty project and task path segments. Callers
// authenticate before resolving or rejecting resource visibility.
func ParseThreadFramesPath(path string) (projectID, threadID string, ok bool) {
	if !strings.HasPrefix(path, "/api/v1/projects/") || !strings.HasSuffix(path, "/frames") {
		return "", "", false
	}
	if strings.ContainsAny(path, "?#* ") {
		return "", "", false
	}
	segments := strings.Split(strings.TrimPrefix(path, "/"), "/")
	if len(segments) != 7 {
		return "", "", false
	}
	if segments[0] != "api" || segments[1] != "v1" || segments[2] != "projects" ||
		segments[4] != "threads" || segments[6] != "frames" {
		return "", "", false
	}
	if segments[3] == "" || segments[5] == "" {
		return "", "", false
	}
	return segments[3], segments[5], true
}

// ThreadStreamPath returns the HTTP SSE stream path for one thread's live
// stream.
func ThreadStreamPath(projectID, threadID string) (string, error) {
	if !validID(projectID) {
		return "", invalid("project_id is invalid")
	}
	if !validID(threadID) {
		return "", invalid("thread_id is invalid")
	}
	return "/api/v1/projects/" + projectID + "/threads/" + threadID + "/stream", nil
}

// ParseThreadStreamPath matches
// /api/v1/projects/{project}/threads/{thread}/stream and returns the raw
// non-empty project and thread path segments. Callers authenticate before
// resolving or rejecting resource visibility.
func ParseThreadStreamPath(path string) (projectID, threadID string, ok bool) {
	if !strings.HasPrefix(path, "/api/v1/projects/") || !strings.HasSuffix(path, "/stream") {
		return "", "", false
	}
	if strings.ContainsAny(path, "?#* ") {
		return "", "", false
	}
	segments := strings.Split(strings.TrimPrefix(path, "/"), "/")
	if len(segments) != 7 {
		return "", "", false
	}
	if segments[0] != "api" || segments[1] != "v1" || segments[2] != "projects" ||
		segments[4] != "threads" || segments[6] != "stream" {
		return "", "", false
	}
	if segments[3] == "" || segments[5] == "" {
		return "", "", false
	}
	return segments[3], segments[5], true
}

// Validate checks the publish request against either the ephemeral live-frame
// schema (ephemeral == true) or the durable room-frame schema (ephemeral == false).
func (r ThreadPublishRequest) Validate(ephemeral bool) error {
	if ephemeral {
		if !ValidThreadLiveKind(r.Kind) {
			return invalid("unknown thread live kind %q (allowed: %s)", r.Kind, strings.Join(threadLiveKinds[:], ", "))
		}
		if r.ID != "" {
			return invalid("ephemeral thread publish must not set id")
		}
		if len(r.Mentions) > 0 {
			return invalid("ephemeral thread publish must not set mentions")
		}
		if len(r.Refs) > 0 {
			return invalid("ephemeral thread publish must not set refs")
		}
		if err := validateThreadBody(r.Body); err != nil {
			return err
		}
		if err := validateThreadMeta(r.Meta); err != nil {
			return err
		}
		encoded, err := json.Marshal(r)
		if err != nil {
			return invalid("thread live publish request cannot be encoded")
		}
		if len(encoded) > ThreadMaxLiveBytes {
			return invalid("thread live publish request is %d bytes; at most %d are allowed", len(encoded), ThreadMaxLiveBytes)
		}
		return nil
	}

	if r.ID != "" && !validThreadToken(r.ID, ThreadMaxIDBytes) {
		return invalid("thread frame id is invalid")
	}
	if !ValidThreadKind(r.Kind) {
		return invalid("unknown thread kind %q (allowed: %s)", r.Kind, strings.Join(threadKinds[:], ", "))
	}
	if err := validateThreadMentions(r.Mentions); err != nil {
		return err
	}
	if err := validateThreadBody(r.Body); err != nil {
		return err
	}
	if err := validateThreadRefs(r.Refs); err != nil {
		return err
	}
	if err := validateThreadMeta(r.Meta); err != nil {
		return err
	}
	encoded, err := json.Marshal(r)
	if err != nil {
		return invalid("thread publish request cannot be encoded")
	}
	if len(encoded) > ThreadMaxFrameBytes {
		return invalid("thread publish request is %d bytes; at most %d are allowed", len(encoded), ThreadMaxFrameBytes)
	}
	return nil
}

// Validate checks a committed durable thread frame against all wire bounds and
// encoding constraints.
func (f ThreadFrame) Validate() error {
	if !validThreadToken(f.ID, ThreadMaxIDBytes) {
		return invalid("thread frame id is invalid")
	}
	if f.Seq == 0 {
		return invalid("thread frame seq must be positive")
	}
	if f.TS.IsZero() {
		return invalid("thread frame ts is zero")
	}
	if !ValidThreadKind(f.Kind) {
		return invalid("unknown thread kind %q (allowed: %s)", f.Kind, strings.Join(threadKinds[:], ", "))
	}
	if !validThreadToken(f.Author, ThreadMaxAuthorBytes) {
		return invalid("thread frame author is invalid")
	}
	if err := validateThreadMentions(f.Mentions); err != nil {
		return err
	}
	if err := validateThreadBody(f.Body); err != nil {
		return err
	}
	if err := validateThreadRefs(f.Refs); err != nil {
		return err
	}
	if err := validateThreadMeta(f.Meta); err != nil {
		return err
	}
	encoded, err := json.Marshal(f)
	if err != nil {
		return invalid("thread frame cannot be encoded")
	}
	if len(encoded) > ThreadMaxFrameBytes {
		return invalid("thread frame is %d bytes; at most %d are allowed", len(encoded), ThreadMaxFrameBytes)
	}
	return nil
}

// Validate checks an ephemeral live thread frame against all wire bounds and
// encoding constraints.
func (f ThreadLiveFrame) Validate() error {
	if f.TS.IsZero() {
		return invalid("thread live frame ts is zero")
	}
	if !ValidThreadLiveKind(f.Kind) {
		return invalid("unknown thread live kind %q", f.Kind)
	}
	if !validThreadToken(f.Author, ThreadMaxAuthorBytes) {
		return invalid("thread live frame author is invalid")
	}
	if err := validateThreadBody(f.Body); err != nil {
		return err
	}
	if err := validateThreadMeta(f.Meta); err != nil {
		return err
	}
	encoded, err := json.Marshal(f)
	if err != nil {
		return invalid("thread live frame cannot be encoded")
	}
	if len(encoded) > ThreadMaxLiveBytes {
		return invalid("thread live frame is %d bytes; at most %d are allowed", len(encoded), ThreadMaxLiveBytes)
	}
	return nil
}

func validThreadToken(value string, maxBytes int) bool {
	if value == "" || len(value) > maxBytes {
		return false
	}
	for index := 0; index < len(value); index++ {
		ch := value[index]
		if ch <= 0x20 || ch >= 0x7f {
			return false
		}
	}
	return true
}

func validThreadText(value string) bool {
	return utf8.ValidString(value) && strings.IndexByte(value, 0) < 0
}

func validateThreadBody(body string) error {
	if len(body) > ThreadMaxBodyBytes {
		return invalid("thread body is %d bytes; at most %d are allowed", len(body), ThreadMaxBodyBytes)
	}
	if !validThreadText(body) {
		return invalid("thread body must be valid UTF-8 without NUL bytes")
	}
	return nil
}

func validateThreadMentions(mentions []string) error {
	if len(mentions) > ThreadMaxMentions {
		return invalid("thread mentions has %d entries; at most %d are allowed", len(mentions), ThreadMaxMentions)
	}
	for _, mention := range mentions {
		if mention == "" {
			return invalid("thread mention is empty")
		}
		if len(mention) > ThreadMaxMentionBytes {
			return invalid("thread mention is %d bytes; at most %d are allowed", len(mention), ThreadMaxMentionBytes)
		}
		if !validThreadText(mention) {
			return invalid("thread mention must be valid UTF-8 without NUL bytes")
		}
	}
	return nil
}

func validateThreadRefs(refs []string) error {
	if len(refs) > ThreadMaxRefs {
		return invalid("thread refs has %d entries; at most %d are allowed", len(refs), ThreadMaxRefs)
	}
	for _, ref := range refs {
		if ref == "" {
			return invalid("thread ref is empty")
		}
		if len(ref) > ThreadMaxRefBytes {
			return invalid("thread ref is %d bytes; at most %d are allowed", len(ref), ThreadMaxRefBytes)
		}
		if !validThreadText(ref) {
			return invalid("thread ref must be valid UTF-8 without NUL bytes")
		}
	}
	return nil
}

func validateThreadMeta(meta map[string]string) error {
	if len(meta) > ThreadMaxMetaEntries {
		return invalid("thread meta has %d entries; at most %d are allowed", len(meta), ThreadMaxMetaEntries)
	}
	for key, value := range meta {
		if key == "" {
			return invalid("thread meta key is empty")
		}
		if len(key) > ThreadMaxMetaKeyBytes {
			return invalid("thread meta key is %d bytes; at most %d are allowed", len(key), ThreadMaxMetaKeyBytes)
		}
		if !validThreadText(key) {
			return invalid("thread meta key must be valid UTF-8 without NUL bytes")
		}
		if len(value) > ThreadMaxMetaValueBytes {
			return invalid("thread meta value is %d bytes; at most %d are allowed", len(value), ThreadMaxMetaValueBytes)
		}
		if !validThreadText(value) {
			return invalid("thread meta value must be valid UTF-8 without NUL bytes")
		}
	}
	return nil
}
