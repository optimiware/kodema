// Package thread declares the domain contracts and ThreadBus port for Live
// NATS JetStream Thread Rooms.
//
// Each open task has a project-scoped thread room that carries ordered durable
// frames (chat, prompt, agent, diff, ci, decision) and ephemeral live frames
// (delta, presence). When a task settles, its durable frames are archived to
// the content-addressed KV store and linked from the task as a
// "thread-archive:kv://sha256:<64-lowercase-hex>" reference.
package thread

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/kv"
	"github.com/optimiware/kodema/internal/fault"
)

// Kind classifies one durable frame in a task thread room.
type Kind string

const (
	// KindChat is a human or service chat message in the room.
	KindChat Kind = api.ThreadKindChat
	// KindPrompt is a prompt submitted to an agent or workflow.
	KindPrompt Kind = api.ThreadKindPrompt
	// KindAgent is a durable agent response or status message.
	KindAgent Kind = api.ThreadKindAgent
	// KindDiff records a code diff or patch reference.
	KindDiff Kind = api.ThreadKindDiff
	// KindCI records a CI or verification observation.
	KindCI Kind = api.ThreadKindCI
	// KindDecision records a durable decision or outcome note.
	KindDecision Kind = api.ThreadKindDecision
)

var kindTable = [...]Kind{
	KindChat,
	KindPrompt,
	KindAgent,
	KindDiff,
	KindCI,
	KindDecision,
}

// Kinds returns every durable frame kind in declaration order.
func Kinds() []Kind {
	return append([]Kind(nil), kindTable[:]...)
}

// Valid reports whether kind is one of the declared durable frame kinds.
func (k Kind) Valid() bool {
	for _, candidate := range kindTable {
		if k == candidate {
			return true
		}
	}
	return false
}

// LiveKind classifies one ephemeral live frame in a task thread room.
type LiveKind string

const (
	// LiveKindDelta carries an incremental streaming output chunk.
	LiveKindDelta LiveKind = api.ThreadLiveKindDelta
	// LiveKindPresence carries ephemeral participant presence or activity state.
	LiveKindPresence LiveKind = api.ThreadLiveKindPresence
)

var liveKindTable = [...]LiveKind{
	LiveKindDelta,
	LiveKindPresence,
}

// LiveKinds returns every ephemeral live frame kind in declaration order.
func LiveKinds() []LiveKind {
	return append([]LiveKind(nil), liveKindTable[:]...)
}

// Valid reports whether kind is one of the declared live frame kinds.
func (k LiveKind) Valid() bool {
	for _, candidate := range liveKindTable {
		if k == candidate {
			return true
		}
	}
	return false
}

// SystemAuthor is the canonical author identifier for system-emitted thread frames.
const SystemAuthor = "system"

// Thread room bounds and retention policy constants.
const (
	MaxBodyBytes      = api.ThreadMaxBodyBytes
	MaxFrameBytes     = api.ThreadMaxFrameBytes
	MaxLiveBytes      = api.ThreadMaxLiveBytes
	MaxMentions       = api.ThreadMaxMentions
	MaxRefs           = api.ThreadMaxRefs
	MaxMetaEntries    = api.ThreadMaxMetaEntries
	MaxMetaKeyBytes   = api.ThreadMaxMetaKeyBytes
	MaxMetaValueBytes = api.ThreadMaxMetaValueBytes
	MaxAuthorBytes    = api.ThreadMaxAuthorBytes
	MaxIDBytes        = api.ThreadMaxIDBytes
	MaxMentionBytes   = api.ThreadMaxMentionBytes
	MaxRefBytes       = api.ThreadMaxRefBytes
	ArchiveRefPrefix  = api.ThreadArchiveRefPrefix
	KVURIPrefix       = api.ThreadKVURIPrefix
	MaxRoomMessages   = 2000
	DuplicateWindow   = time.Hour
)

// Frame is one durable frame in a task thread room.
type Frame struct {
	ID       string            `json:"id"`
	Seq      uint64            `json:"seq"`
	TS       time.Time         `json:"ts"`
	Kind     Kind              `json:"kind"`
	Author   string            `json:"author"`
	Mentions []string          `json:"mentions,omitempty"`
	Body     string            `json:"body,omitempty"`
	Refs     []string          `json:"refs,omitempty"`
	Meta     map[string]string `json:"meta,omitempty"`
}

// LiveFrame is one ephemeral live delta or presence frame in a task thread room.
type LiveFrame struct {
	TS     time.Time         `json:"ts"`
	Kind   LiveKind          `json:"kind"`
	Author string            `json:"author"`
	Body   string            `json:"body,omitempty"`
	Meta   map[string]string `json:"meta,omitempty"`
}

// Clone returns a deep copy of f so callers cannot mutate shared slices or maps.
func (f Frame) Clone() Frame {
	cloned := f
	if f.Mentions != nil {
		cloned.Mentions = append([]string(nil), f.Mentions...)
	}
	if f.Refs != nil {
		cloned.Refs = append([]string(nil), f.Refs...)
	}
	if f.Meta != nil {
		cloned.Meta = make(map[string]string, len(f.Meta))
		for key, value := range f.Meta {
			cloned.Meta[key] = value
		}
	}
	return cloned
}

// Clone returns a deep copy of f so callers cannot mutate shared metadata maps.
func (f LiveFrame) Clone() LiveFrame {
	cloned := f
	if f.Meta != nil {
		cloned.Meta = make(map[string]string, len(f.Meta))
		for key, value := range f.Meta {
			cloned.Meta[key] = value
		}
	}
	return cloned
}

// ToAPI converts f into its public wire DTO with deep-copied slices and maps.
func (f Frame) ToAPI() api.ThreadFrame {
	cloned := f.Clone()
	return api.ThreadFrame{
		ID:       cloned.ID,
		Seq:      cloned.Seq,
		TS:       cloned.TS,
		Kind:     string(cloned.Kind),
		Author:   cloned.Author,
		Mentions: cloned.Mentions,
		Body:     cloned.Body,
		Refs:     cloned.Refs,
		Meta:     cloned.Meta,
	}
}

// ToAPI converts f into its public wire DTO with a deep-copied metadata map.
func (f LiveFrame) ToAPI() api.ThreadLiveFrame {
	cloned := f.Clone()
	return api.ThreadLiveFrame{
		TS:     cloned.TS,
		Kind:   string(cloned.Kind),
		Author: cloned.Author,
		Body:   cloned.Body,
		Meta:   cloned.Meta,
	}
}

// FrameFromAPI validates and converts a wire ThreadFrame into a domain Frame.
func FrameFromAPI(wire api.ThreadFrame) (Frame, error) {
	frame := Frame{
		ID:       wire.ID,
		Seq:      wire.Seq,
		TS:       wire.TS,
		Kind:     Kind(wire.Kind),
		Author:   wire.Author,
		Mentions: wire.Mentions,
		Body:     wire.Body,
		Refs:     wire.Refs,
		Meta:     wire.Meta,
	}.Clone()
	if err := frame.Validate(); err != nil {
		return Frame{}, err
	}
	return frame, nil
}

// LiveFrameFromAPI validates and converts a wire ThreadLiveFrame into a domain LiveFrame.
func LiveFrameFromAPI(wire api.ThreadLiveFrame) (LiveFrame, error) {
	frame := LiveFrame{
		TS:     wire.TS,
		Kind:   LiveKind(wire.Kind),
		Author: wire.Author,
		Body:   wire.Body,
		Meta:   wire.Meta,
	}.Clone()
	if err := frame.Validate(); err != nil {
		return LiveFrame{}, err
	}
	return frame, nil
}

// Validate checks a committed durable frame against all domain bounds and
// serialization limits. Failures use fault.InvalidInput.
func (f Frame) Validate() error {
	if err := validateFrameCommon(f); err != nil {
		return err
	}
	if f.Seq == 0 {
		return fault.New(fault.InvalidInput, "thread frame seq must be positive")
	}
	encoded, err := json.Marshal(f)
	if err != nil {
		return fault.Wrap(fault.InvalidInput, "thread frame cannot be encoded", err)
	}
	if len(encoded) > MaxFrameBytes {
		return fault.New(fault.InvalidInput, fmt.Sprintf("thread frame is %d bytes; at most %d are allowed", len(encoded), MaxFrameBytes))
	}
	return nil
}

// ValidateForPublish checks a durable frame prior to ThreadBus publication.
// Seq may be zero because the ThreadBus assigns the authoritative sequence;
// serialized size is checked with math.MaxUint64 stamped into Seq so the
// committed frame cannot exceed MaxFrameBytes after sequence assignment.
func (f Frame) ValidateForPublish() error {
	if err := validateFrameCommon(f); err != nil {
		return err
	}
	probe := f
	probe.Seq = math.MaxUint64
	encoded, err := json.Marshal(probe)
	if err != nil {
		return fault.Wrap(fault.InvalidInput, "thread frame cannot be encoded", err)
	}
	if len(encoded) > MaxFrameBytes {
		return fault.New(fault.InvalidInput, fmt.Sprintf("thread frame is %d bytes with max seq; at most %d are allowed", len(encoded), MaxFrameBytes))
	}
	return nil
}

// Validate checks an ephemeral live frame against all domain bounds and
// serialization limits. Failures use fault.InvalidInput.
func (f LiveFrame) Validate() error {
	if f.TS.IsZero() {
		return fault.New(fault.InvalidInput, "thread live frame ts is zero")
	}
	if !f.Kind.Valid() {
		return fault.New(fault.InvalidInput, fmt.Sprintf("unknown thread live kind %q (allowed: delta, presence)", f.Kind))
	}
	if !validPrintableToken(f.Author, MaxAuthorBytes) {
		return fault.New(fault.InvalidInput, "thread live frame author is invalid")
	}
	if err := validateBody(f.Body); err != nil {
		return err
	}
	if err := validateMeta(f.Meta); err != nil {
		return err
	}
	encoded, err := json.Marshal(f)
	if err != nil {
		return fault.Wrap(fault.InvalidInput, "thread live frame cannot be encoded", err)
	}
	if len(encoded) > MaxLiveBytes {
		return fault.New(fault.InvalidInput, fmt.Sprintf("thread live frame is %d bytes; at most %d are allowed", len(encoded), MaxLiveBytes))
	}
	return nil
}

// KVURI converts a canonical kv.Key ("kv:sha256:<64-lowercase-hex>") into its
// thread URI form ("kv://sha256:<64-lowercase-hex>").
func KVURI(key kv.Key) (string, error) {
	canonical, err := kv.ParseKey(string(key))
	if err != nil {
		return "", err
	}
	uri, ok := api.KVURIForKey(string(canonical))
	if !ok {
		return "", fault.New(fault.InvalidInput, fmt.Sprintf("kv key %q is invalid", key))
	}
	return uri, nil
}

// ParseKVURI parses a thread KV URI ("kv://sha256:<64-lowercase-hex>") into a
// canonical kv.Key ("kv:sha256:<64-lowercase-hex>").
func ParseKVURI(uri string) (kv.Key, error) {
	rawKey, ok := api.KVKeyFromURI(uri)
	if !ok {
		return "", fault.New(fault.InvalidInput, fmt.Sprintf("kv uri must match %s<64-lowercase-hex>", KVURIPrefix))
	}
	return kv.ParseKey(rawKey)
}

// ArchiveRef formats a canonical kv.Key as a settled thread archive reference
// ("thread-archive:kv://sha256:<64-lowercase-hex>").
func ArchiveRef(key kv.Key) (string, error) {
	uri, err := KVURI(key)
	if err != nil {
		return "", err
	}
	return ArchiveRefPrefix + uri, nil
}

// ParseArchiveRef parses a settled thread archive reference
// ("thread-archive:kv://sha256:<64-lowercase-hex>") into its canonical kv.Key.
func ParseArchiveRef(ref string) (kv.Key, error) {
	uri, ok := strings.CutPrefix(ref, ArchiveRefPrefix)
	if !ok {
		return "", fault.New(fault.InvalidInput, fmt.Sprintf("thread archive reference must match %s%s<64-lowercase-hex>", ArchiveRefPrefix, KVURIPrefix))
	}
	key, err := ParseKVURI(uri)
	if err != nil {
		return "", fault.Wrap(fault.InvalidInput, fmt.Sprintf("thread archive reference must match %s%s<64-lowercase-hex>", ArchiveRefPrefix, KVURIPrefix), err)
	}
	return key, nil
}

// ExtractArchiveKeys scans a slice of task message references and returns all
// valid settled thread archive kv.Keys in first-seen order without duplicates.
func ExtractArchiveKeys(refs []string) []kv.Key {
	var keys []kv.Key
	var seen map[kv.Key]struct{}
	for _, ref := range refs {
		key, err := ParseArchiveRef(ref)
		if err != nil {
			continue
		}
		if seen == nil {
			seen = make(map[kv.Key]struct{})
		}
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		keys = append(keys, key)
	}
	return keys
}

// FormatAuthor derives the canonical thread author identifier from a verified
// principal ("human/<id>", "service/<id>", or "execution/<execution_id>").
func FormatAuthor(principal identity.Principal) (string, error) {
	if err := principal.Validate(); err != nil {
		return "", err
	}
	var author string
	switch principal.Kind {
	case identity.KindHuman:
		author = "human/" + string(principal.ID)
	case identity.KindService:
		author = "service/" + string(principal.ID)
	case identity.KindExecution:
		if principal.ExecutionID != "" {
			author = "execution/" + string(principal.ExecutionID)
		} else {
			author = "execution/" + string(principal.ID)
		}
	default:
		return "", fault.New(fault.InvalidInput, fmt.Sprintf("unknown principal kind %q", principal.Kind))
	}
	if !validPrintableToken(author, MaxAuthorBytes) {
		return "", fault.New(fault.InvalidInput, "formatted thread author is invalid")
	}
	return author, nil
}

func validateFrameCommon(f Frame) error {
	if !validPrintableToken(f.ID, MaxIDBytes) {
		return fault.New(fault.InvalidInput, "thread frame id is invalid")
	}
	if f.TS.IsZero() {
		return fault.New(fault.InvalidInput, "thread frame ts is zero")
	}
	if !f.Kind.Valid() {
		return fault.New(fault.InvalidInput, fmt.Sprintf("unknown thread kind %q (allowed: chat, prompt, agent, diff, ci, decision)", f.Kind))
	}
	if !validPrintableToken(f.Author, MaxAuthorBytes) {
		return fault.New(fault.InvalidInput, "thread frame author is invalid")
	}
	if err := validateBody(f.Body); err != nil {
		return err
	}
	if err := validateMentions(f.Mentions); err != nil {
		return err
	}
	if err := validateRefs(f.Refs); err != nil {
		return err
	}
	return validateMeta(f.Meta)
}

func validPrintableToken(value string, maxBytes int) bool {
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

func validText(value string) bool {
	return utf8.ValidString(value) && strings.IndexByte(value, 0) < 0
}

func validateBody(body string) error {
	if len(body) > MaxBodyBytes {
		return fault.New(fault.InvalidInput, fmt.Sprintf("thread body is %d bytes; at most %d are allowed", len(body), MaxBodyBytes))
	}
	if !validText(body) {
		return fault.New(fault.InvalidInput, "thread body must be valid UTF-8 without NUL bytes")
	}
	return nil
}

func validateMentions(mentions []string) error {
	if len(mentions) > MaxMentions {
		return fault.New(fault.InvalidInput, fmt.Sprintf("thread mentions has %d entries; at most %d are allowed", len(mentions), MaxMentions))
	}
	for _, mention := range mentions {
		if mention == "" {
			return fault.New(fault.InvalidInput, "thread mention is empty")
		}
		if len(mention) > MaxMentionBytes {
			return fault.New(fault.InvalidInput, fmt.Sprintf("thread mention is %d bytes; at most %d are allowed", len(mention), MaxMentionBytes))
		}
		if !validText(mention) {
			return fault.New(fault.InvalidInput, "thread mention must be valid UTF-8 without NUL bytes")
		}
	}
	return nil
}

func validateRefs(refs []string) error {
	if len(refs) > MaxRefs {
		return fault.New(fault.InvalidInput, fmt.Sprintf("thread refs has %d entries; at most %d are allowed", len(refs), MaxRefs))
	}
	for _, ref := range refs {
		if ref == "" {
			return fault.New(fault.InvalidInput, "thread ref is empty")
		}
		if len(ref) > MaxRefBytes {
			return fault.New(fault.InvalidInput, fmt.Sprintf("thread ref is %d bytes; at most %d are allowed", len(ref), MaxRefBytes))
		}
		if !validText(ref) {
			return fault.New(fault.InvalidInput, "thread ref must be valid UTF-8 without NUL bytes")
		}
	}
	return nil
}

func validateMeta(meta map[string]string) error {
	if len(meta) > MaxMetaEntries {
		return fault.New(fault.InvalidInput, fmt.Sprintf("thread meta has %d entries; at most %d are allowed", len(meta), MaxMetaEntries))
	}
	for key, value := range meta {
		if key == "" {
			return fault.New(fault.InvalidInput, "thread meta key is empty")
		}
		if len(key) > MaxMetaKeyBytes {
			return fault.New(fault.InvalidInput, fmt.Sprintf("thread meta key is %d bytes; at most %d are allowed", len(key), MaxMetaKeyBytes))
		}
		if !validText(key) {
			return fault.New(fault.InvalidInput, "thread meta key must be valid UTF-8 without NUL bytes")
		}
		if len(value) > MaxMetaValueBytes {
			return fault.New(fault.InvalidInput, fmt.Sprintf("thread meta value is %d bytes; at most %d are allowed", len(value), MaxMetaValueBytes))
		}
		if !validText(value) {
			return fault.New(fault.InvalidInput, "thread meta value must be valid UTF-8 without NUL bytes")
		}
	}
	return nil
}
