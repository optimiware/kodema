// Package thread owns shared work and its durable and ephemeral room frames.
// Settled rooms remain readable until purge. Only historical rooms use KV archives.
package thread

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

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

func (k Kind) Valid() bool { return api.ValidThreadKind(string(k)) }

// LiveKind classifies one ephemeral live frame in a task thread room.
type LiveKind string

const (
	// LiveKindDelta carries an incremental streaming output chunk.
	LiveKindDelta LiveKind = api.ThreadLiveKindDelta
	// LiveKindPresence carries ephemeral participant presence or activity state.
	LiveKindPresence LiveKind = api.ThreadLiveKindPresence
	// LiveKindActivity carries ephemeral live tool or progress activity updates.
	LiveKindActivity LiveKind = api.ThreadLiveKindActivity
)

func (k LiveKind) Valid() bool { return api.ValidThreadLiveKind(string(k)) }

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
	ID            string                  `json:"id"`
	Seq           uint64                  `json:"seq"`
	TS            time.Time               `json:"ts"`
	Kind          Kind                    `json:"kind"`
	Author        string                  `json:"author"`
	Mentions      []string                `json:"mentions,omitempty"`
	Body          string                  `json:"body,omitempty"`
	Refs          []string                `json:"refs,omitempty"`
	Meta          map[string]string       `json:"meta,omitempty"`
	ToolSummaries []api.ThreadToolSummary `json:"tool_summaries,omitempty"`
}

// LiveFrame is one ephemeral live delta or presence frame in a task thread room.
type LiveFrame struct {
	TS     time.Time         `json:"ts"`
	Kind   LiveKind          `json:"kind"`
	Author string            `json:"author"`
	Body   string            `json:"body,omitempty"`
	Meta   map[string]string `json:"meta,omitempty"`
}

func (f Frame) Clone() Frame {
	f.Mentions = slices.Clone(f.Mentions)
	f.Refs = slices.Clone(f.Refs)
	f.Meta = maps.Clone(f.Meta)
	f.ToolSummaries = slices.Clone(f.ToolSummaries)
	return f
}

func (f LiveFrame) Clone() LiveFrame {
	f.Meta = maps.Clone(f.Meta)
	return f
}

// ToAPI converts f into its public wire DTO with deep-copied slices and maps.
func (f Frame) ToAPI() api.ThreadFrame {
	return f.Clone().wire()
}

func (f Frame) wire() api.ThreadFrame {
	return api.ThreadFrame{
		ID: f.ID, Seq: f.Seq, TS: f.TS, Kind: string(f.Kind), Author: f.Author,
		Mentions: f.Mentions, Body: f.Body, Refs: f.Refs, Meta: f.Meta, ToolSummaries: f.ToolSummaries,
	}
}

// ToAPI converts f into its public wire DTO with a deep-copied metadata map.
func (f LiveFrame) ToAPI() api.ThreadLiveFrame {
	return f.Clone().wire()
}

func (f LiveFrame) wire() api.ThreadLiveFrame {
	return api.ThreadLiveFrame{TS: f.TS, Kind: string(f.Kind), Author: f.Author, Body: f.Body, Meta: f.Meta}
}

// ValidateForPublish checks a durable frame prior to ThreadBus publication.
// Seq may be zero because the ThreadBus assigns the authoritative sequence;
// serialized size is checked with math.MaxUint64 stamped into Seq so the
// committed frame cannot exceed MaxFrameBytes after sequence assignment.
func (f Frame) ValidateForPublish() error {
	probe := f.wire()
	probe.Seq = math.MaxUint64
	if err := probe.Validate(); err != nil {
		return fault.Wrap(fault.InvalidInput, err.Error(), err)
	}
	return nil
}

func (f LiveFrame) Validate() error {
	if err := f.wire().Validate(); err != nil {
		return fault.Wrap(fault.InvalidInput, err.Error(), err)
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
