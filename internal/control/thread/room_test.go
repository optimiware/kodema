package thread

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/kv"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
)

func TestKindsAndLiveKinds(t *testing.T) {
	for _, k := range []Kind{KindChat, KindPrompt, KindAgent, KindDiff, KindCI, KindDecision} {
		if !k.Valid() {
			t.Errorf("Kind(%q).Valid() = false; want true", k)
		}
	}
	if Kind("unknown").Valid() || Kind("").Valid() {
		t.Errorf("invalid Kind reported valid")
	}

	for _, k := range []LiveKind{LiveKindDelta, LiveKindPresence, LiveKindActivity} {
		if !k.Valid() {
			t.Errorf("LiveKind(%q).Valid() = false; want true", k)
		}
	}
	if LiveKind("chat").Valid() || LiveKind("").Valid() {
		t.Errorf("invalid LiveKind reported valid")
	}
}

func TestKVURIAndArchiveRefHelpers(t *testing.T) {
	key1 := kv.KeyFor([]byte("frame-one\n"))
	key2 := kv.KeyFor([]byte("frame-two\n"))

	uri1, err := KVURI(key1)
	if err != nil {
		t.Fatalf("KVURI(%q): %v", key1, err)
	}
	if !strings.HasPrefix(uri1, KVURIPrefix) {
		t.Fatalf("KVURI = %q; want prefix %q", uri1, KVURIPrefix)
	}
	parsedKey, err := ParseKVURI(uri1)
	if err != nil {
		t.Fatalf("ParseKVURI(%q): %v", uri1, err)
	}
	if parsedKey != key1 {
		t.Fatalf("ParseKVURI(%q) = %q; want %q", uri1, parsedKey, key1)
	}

	ref1, err := ArchiveRef(key1)
	if err != nil {
		t.Fatalf("ArchiveRef(%q): %v", key1, err)
	}
	ref2, err := ArchiveRef(key2)
	if err != nil {
		t.Fatalf("ArchiveRef(%q): %v", key2, err)
	}
	if want := ArchiveRefPrefix + uri1; ref1 != want {
		t.Fatalf("ArchiveRef = %q; want %q", ref1, want)
	}
	gotKey1, err := ParseArchiveRef(ref1)
	if err != nil {
		t.Fatalf("ParseArchiveRef(%q): %v", ref1, err)
	}
	if gotKey1 != key1 {
		t.Fatalf("ParseArchiveRef(%q) = %q; want %q", ref1, gotKey1, key1)
	}

	// Reject malformed / uppercase keys and URIs.
	upperKey := kv.Key(kv.KeyPrefix + strings.ToUpper(strings.TrimPrefix(string(key1), kv.KeyPrefix)))
	assertFaultInvalid(t, func() error { _, err := KVURI(upperKey); return err }())
	assertFaultInvalid(t, func() error { _, err := KVURI("kv:sha256:short"); return err }())
	assertFaultInvalid(t, func() error { _, err := ArchiveRef(upperKey); return err }())

	upperURI := KVURIPrefix + strings.ToUpper(strings.TrimPrefix(uri1, KVURIPrefix))
	assertFaultInvalid(t, func() error { _, err := ParseKVURI(upperURI); return err }())
	assertFaultInvalid(t, func() error { _, err := ParseKVURI(string(key1)); return err }())
	assertFaultInvalid(t, func() error { _, err := ParseKVURI(KVURIPrefix + "1234"); return err }())

	assertFaultInvalid(t, func() error { _, err := ParseArchiveRef(uri1); return err }())
	assertFaultInvalid(t, func() error { _, err := ParseArchiveRef(ArchiveRefPrefix + string(key1)); return err }())
	assertFaultInvalid(t, func() error { _, err := ParseArchiveRef(ArchiveRefPrefix + upperURI); return err }())

	// ExtractArchiveKeys preserves order, ignores non-archive refs, and deduplicates.
	extracted := ExtractArchiveKeys([]string{
		"commit:abc123",
		ref1,
		"thread-archive:kv:sha256:bad",
		ref2,
		ref1,
		"https://example.com/pr/1",
	})
	if len(extracted) != 2 || extracted[0] != key1 || extracted[1] != key2 {
		t.Fatalf("ExtractArchiveKeys = %v; want [%q %q]", extracted, key1, key2)
	}
	if empty := ExtractArchiveKeys([]string{"commit:abc123", ""}); len(empty) != 0 {
		t.Fatalf("ExtractArchiveKeys non-matching = %v; want empty", empty)
	}
}

func TestFormatAuthor(t *testing.T) {
	scope := tenancy.Scope{TenantID: "ten-1", ProjectID: "proj-1"}

	human := identity.Principal{
		ID:      "usr-alice",
		Kind:    identity.KindHuman,
		Scope:   scope,
		Roles:   []tenancy.Role{tenancy.RoleEngineer},
		Enabled: true,
	}
	got, err := FormatAuthor(human)
	if err != nil || got != "human/usr-alice" {
		t.Fatalf("FormatAuthor(human) = (%q, %v); want (human/usr-alice, nil)", got, err)
	}

	svc := identity.Principal{
		ID:      "svc-ci-bot",
		Kind:    identity.KindService,
		Scope:   scope,
		Roles:   []tenancy.Role{tenancy.RoleOperator},
		Enabled: true,
	}
	got, err = FormatAuthor(svc)
	if err != nil || got != "service/svc-ci-bot" {
		t.Fatalf("FormatAuthor(service) = (%q, %v); want (service/svc-ci-bot, nil)", got, err)
	}

	exec := identity.Principal{
		ID:          "exec-principal-1",
		Kind:        identity.KindExecution,
		Scope:       scope,
		Enabled:     true,
		ExecutionID: "exec-42",
	}
	got, err = FormatAuthor(exec)
	if err != nil || got != "execution/exec-42" {
		t.Fatalf("FormatAuthor(execution) = (%q, %v); want (execution/exec-42, nil)", got, err)
	}

	// Invalid principals are rejected with fault.InvalidInput.
	invalidPrincipals := []identity.Principal{
		{},
		{ID: "bad/id", Kind: identity.KindHuman, Scope: scope},
		{ID: "usr-1", Kind: "ghost", Scope: scope},
		{ID: "usr-1", Kind: identity.KindHuman, Scope: scope, ExecutionID: "exec-1"},
		{ID: "svc-1", Kind: identity.KindService, Scope: scope, Roles: []tenancy.Role{tenancy.RoleAdmin}},
		{ID: "exec-1", Kind: identity.KindExecution, Scope: scope}, // missing ExecutionID
		{ID: "usr-1", Kind: identity.KindHuman, Scope: tenancy.Scope{}},
	}
	for i, bad := range invalidPrincipals {
		_, err := FormatAuthor(bad)
		if err == nil {
			t.Errorf("case %d: FormatAuthor(%+v) succeeded; want error", i, bad)
			continue
		}
		assertFaultInvalid(t, err)
	}
}

func TestRoomValidate(t *testing.T) {
	validRoom := Room{
		Scope:    tenancy.Scope{TenantID: "ten-1", ProjectID: "proj-1"},
		ThreadID: "task-1",
	}
	if err := validRoom.Validate(); err != nil {
		t.Fatalf("valid Room.Validate(): %v", err)
	}

	// Tenant-wide scope (empty ProjectID) must be refused.
	tenantWide := Room{
		Scope:    tenancy.Scope{TenantID: "ten-1"},
		ThreadID: "task-1",
	}
	assertFaultInvalid(t, tenantWide.Validate())

	badRooms := []Room{
		{Scope: tenancy.Scope{TenantID: "", ProjectID: "proj-1"}, ThreadID: "task-1"},
		{Scope: tenancy.Scope{TenantID: "bad/ten", ProjectID: "proj-1"}, ThreadID: "task-1"},
		{Scope: tenancy.Scope{TenantID: "ten-1", ProjectID: "bad/proj"}, ThreadID: "task-1"},
		{Scope: tenancy.Scope{TenantID: "ten-1", ProjectID: "proj-1"}, ThreadID: ""},
		{Scope: tenancy.Scope{TenantID: "ten-1", ProjectID: "proj-1"}, ThreadID: "../escape"},
	}
	for i, bad := range badRooms {
		if err := bad.Validate(); err == nil {
			t.Errorf("case %d: Room(%+v).Validate() succeeded; want error", i, bad)
		} else {
			assertFaultInvalid(t, err)
		}
	}
}

func TestFrameValidationAndPublishSizeGuard(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)

	frame := Frame{
		ID:       "frame-1",
		Seq:      0,
		TS:       now,
		Kind:     KindChat,
		Author:   SystemAuthor,
		Mentions: []string{"human/alice"},
		Body:     "hello",
		Refs:     []string{"kv://sha256:" + strings.Repeat("a", 64)},
		Meta:     map[string]string{"k": "v"},
	}

	// ValidateForPublish allows Seq == 0.
	if err := frame.ValidateForPublish(); err != nil {
		t.Fatalf("ValidateForPublish(Seq=0): %v", err)
	}

	// Exact MaxBodyBytes passes, +1 fails.
	exactBody := frame
	exactBody.Body = strings.Repeat("a", MaxBodyBytes)
	if err := exactBody.ValidateForPublish(); err != nil {
		t.Fatalf("exact MaxBodyBytes failed: %v", err)
	}
	overBody := frame
	overBody.Body = strings.Repeat("a", MaxBodyBytes+1)
	assertFaultInvalid(t, overBody.ValidateForPublish())

	// ValidateForPublish accounts for math.MaxUint64 seq width (20 digits vs 1 digit for Seq=0).
	refs := make([]string, MaxRefs)
	for i := range refs {
		refs[i] = strings.Repeat("r", MaxRefBytes)
	}
	meta := make(map[string]string, MaxMetaEntries)
	for i := range MaxMetaEntries {
		meta[fmt.Sprintf("k%02d", i)] = strings.Repeat("v", MaxMetaValueBytes)
	}
	base := Frame{
		ID:     "frame-boundary",
		Seq:    0,
		TS:     now,
		Kind:   KindDiff,
		Author: "execution/exec-1",
		Refs:   refs,
		Meta:   meta,
		Body:   "x",
	}
	probe := base
	probe.Seq = math.MaxUint64
	probeJSON, err := json.Marshal(probe)
	if err != nil {
		t.Fatalf("marshal probe: %v", err)
	}
	fillLen := MaxFrameBytes - (len(probeJSON) - 1)
	if fillLen <= 0 || fillLen > MaxBodyBytes {
		t.Fatalf("test setup error: fillLen=%d", fillLen)
	}

	exactPublish := base
	exactPublish.Body = strings.Repeat("x", fillLen)
	if err := exactPublish.ValidateForPublish(); err != nil {
		t.Fatalf("exact MaxFrameBytes with MaxUint64 seq failed ValidateForPublish: %v", err)
	}
	// One byte longer still fits when Seq == 0 (19 bytes smaller than MaxUint64),
	// so ValidateForPublish MUST reject it to protect post-stamp serialization.
	overPublish := base
	overPublish.Body = strings.Repeat("x", fillLen+1)
	if rawWithZeroSeq, _ := json.Marshal(overPublish); len(rawWithZeroSeq) > MaxFrameBytes {
		t.Fatalf("test setup expected rawWithZeroSeq <= MaxFrameBytes, got %d", len(rawWithZeroSeq))
	}
	assertFaultInvalid(t, overPublish.ValidateForPublish())

	// LiveFrame exact boundary vs +1.
	liveProbe := LiveFrame{
		TS:     now,
		Kind:   LiveKindDelta,
		Author: "execution/exec-1",
		Body:   "x",
	}
	liveJSON, err := json.Marshal(liveProbe)
	if err != nil {
		t.Fatalf("marshal live probe: %v", err)
	}
	liveFill := MaxLiveBytes - (len(liveJSON) - 1)
	exactLive := liveProbe
	exactLive.Body = strings.Repeat("x", liveFill)
	if err := exactLive.Validate(); err != nil {
		t.Fatalf("exact MaxLiveBytes failed: %v", err)
	}
	overLive := liveProbe
	overLive.Body = strings.Repeat("x", liveFill+1)
	assertFaultInvalid(t, overLive.Validate())

	// Invalid UTF-8 and NUL bytes.
	for _, bad := range []string{string([]byte{0xff, 0xfe}), "a\x00b"} {
		badFrame := frame
		badFrame.Body = bad
		assertFaultInvalid(t, badFrame.ValidateForPublish())

		badLive := liveProbe
		badLive.Body = bad
		assertFaultInvalid(t, badLive.Validate())
	}
}

func TestCloneAndAPIConversionIsolation(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)

	orig := Frame{
		ID:       "frame-1",
		Seq:      7,
		TS:       now,
		Kind:     KindCI,
		Author:   "service/ci",
		Mentions: []string{"human/alice"},
		Body:     "build passed",
		Refs:     []string{"commit:abc"},
		Meta:     map[string]string{"job": "test"},
	}

	cloned := orig.Clone()
	cloned.Mentions[0] = "human/bob"
	cloned.Refs[0] = "commit:def"
	cloned.Meta["job"] = "lint"
	cloned.Meta["extra"] = "added"

	if orig.Mentions[0] != "human/alice" || orig.Refs[0] != "commit:abc" || orig.Meta["job"] != "test" || orig.Meta["extra"] != "" {
		t.Fatalf("Frame.Clone() leaked mutation into original: %+v", orig)
	}

	wire := orig.ToAPI()
	if err := wire.Validate(); err != nil {
		t.Fatalf("ToAPI().Validate(): %v", err)
	}
	wire.Mentions[0] = "mutated"
	wire.Refs[0] = "mutated"
	wire.Meta["job"] = "mutated"
	if orig.Mentions[0] != "human/alice" || orig.Refs[0] != "commit:abc" || orig.Meta["job"] != "test" {
		t.Fatalf("Frame.ToAPI() leaked mutation into original: %+v", orig)
	}

	// LiveFrame Clone + ToAPI isolation.
	origLive := LiveFrame{
		TS:     now,
		Kind:   LiveKindPresence,
		Author: "human/alice",
		Body:   "online",
		Meta:   map[string]string{"tab": "room"},
	}
	clonedLive := origLive.Clone()
	clonedLive.Meta["tab"] = "changed"
	if origLive.Meta["tab"] != "room" {
		t.Fatalf("LiveFrame.Clone() leaked mutation: %+v", origLive)
	}

	liveWire := origLive.ToAPI()
	if err := liveWire.Validate(); err != nil {
		t.Fatalf("LiveFrame.ToAPI().Validate(): %v", err)
	}
	liveWire.Meta["tab"] = "changed"
	if origLive.Meta["tab"] != "room" {
		t.Fatalf("LiveFrame.ToAPI() leaked mutation: %+v", origLive)
	}
}

func assertFaultInvalid(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected fault.InvalidInput, got nil")
	}
	class, ok := fault.ClassOf(err)
	if !ok || class != fault.InvalidInput {
		t.Fatalf("error = %v (class=%q, ok=%v); want fault.InvalidInput", err, class, ok)
	}
}
