package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestTaskThreadPaths(t *testing.T) {
	got, err := TaskThreadPath("proj_1", "task-42")
	if err != nil {
		t.Fatalf("TaskThreadPath valid: %v", err)
	}
	if want := "/api/v1/projects/proj_1/tasks/task-42/thread"; got != want {
		t.Fatalf("TaskThreadPath = %q; want %q", got, want)
	}
	proj, task, ok := ParseTaskThreadPath(got)
	if !ok || proj != "proj_1" || task != "task-42" {
		t.Fatalf("ParseTaskThreadPath(%q) = (%q, %q, %v); want (proj_1, task-42, true)", got, proj, task, ok)
	}

	streamGot, err := TaskThreadStreamPath("proj_1", "task-42")
	if err != nil {
		t.Fatalf("TaskThreadStreamPath valid: %v", err)
	}
	if want := "/api/v1/projects/proj_1/tasks/task-42/thread/stream"; streamGot != want {
		t.Fatalf("TaskThreadStreamPath = %q; want %q", streamGot, want)
	}
	proj, task, ok = ParseTaskThreadStreamPath(streamGot)
	if !ok || proj != "proj_1" || task != "task-42" {
		t.Fatalf("ParseTaskThreadStreamPath(%q) = (%q, %q, %v); want (proj_1, task-42, true)", streamGot, proj, task, ok)
	}

	invalidIDs := []string{
		"",
		".",
		"..",
		"../etc",
		"a/b",
		"a b",
		"a?b",
		"a#b",
		"a*b",
		strings.Repeat("a", maxIDLength+1),
	}
	for _, bad := range invalidIDs {
		if _, err := TaskThreadPath(bad, "task-1"); err == nil {
			t.Errorf("TaskThreadPath(%q, task-1) succeeded; want error", bad)
		}
		if _, err := TaskThreadPath("proj-1", bad); err == nil {
			t.Errorf("TaskThreadPath(proj-1, %q) succeeded; want error", bad)
		}
		if _, err := TaskThreadStreamPath(bad, "task-1"); err == nil {
			t.Errorf("TaskThreadStreamPath(%q, task-1) succeeded; want error", bad)
		}
		if _, err := TaskThreadStreamPath("proj-1", bad); err == nil {
			t.Errorf("TaskThreadStreamPath(proj-1, %q) succeeded; want error", bad)
		}
	}

	badThreadPaths := []string{
		"",
		"/api/v1/projects//tasks/task-1/thread",
		"/api/v1/projects/proj-1/tasks//thread",
		"/api/v1/projects/proj-1/tasks/task-1/thread/stream",
		"/api/v1/projects/proj-1/tasks/task-1/thread/",
		"/api/v1/projects/proj-1/tasks/task-1/thread?ephemeral=true",
		"/api/v1/projects/proj-1/tasks/task-1/thread#frag",
		"/api/v1/projects/proj-1/tasks/task-1/thread*",
		"/api/v1/projects/proj-1/tasks/task 1/thread",
		"/api/v1/projects/proj-1/../tasks/task-1/thread",
		"/api/v1/projects/proj-1/tasks/task-1/extra/thread",
		"/api/v2/projects/proj-1/tasks/task-1/thread",
		"api/v1/projects/proj-1/tasks/task-1/thread",
	}
	for _, path := range badThreadPaths {
		if p, tk, ok := ParseTaskThreadPath(path); ok {
			t.Errorf("ParseTaskThreadPath(%q) = (%q, %q, true); want false", path, p, tk)
		}
	}

	badStreamPaths := []string{
		"",
		"/api/v1/projects//tasks/task-1/thread/stream",
		"/api/v1/projects/proj-1/tasks//thread/stream",
		"/api/v1/projects/proj-1/tasks/task-1/thread",
		"/api/v1/projects/proj-1/tasks/task-1/thread/stream/",
		"/api/v1/projects/proj-1/tasks/task-1/thread/stream?after_seq=1",
		"/api/v1/projects/proj-1/tasks/task-1/thread/stream#frag",
		"/api/v1/projects/proj-1/tasks/task-1/thread/stream*",
		"/api/v1/projects/proj-1/tasks/task 1/thread/stream",
		"/api/v1/projects/proj-1/../tasks/task-1/thread/stream",
		"/api/v1/projects/proj-1/events/stream",
		"/api/v2/projects/proj-1/tasks/task-1/thread/stream",
	}
	for _, path := range badStreamPaths {
		if p, tk, ok := ParseTaskThreadStreamPath(path); ok {
			t.Errorf("ParseTaskThreadStreamPath(%q) = (%q, %q, true); want false", path, p, tk)
		}
	}
}

func TestThreadKinds(t *testing.T) {
	roomKinds := []string{
		ThreadKindChat,
		ThreadKindPrompt,
		ThreadKindAgent,
		ThreadKindDiff,
		ThreadKindCI,
		ThreadKindDecision,
	}
	for _, kind := range roomKinds {
		if !ValidThreadKind(kind) {
			t.Errorf("ValidThreadKind(%q) = false; want true", kind)
		}
		if ValidThreadLiveKind(kind) {
			t.Errorf("ValidThreadLiveKind(%q) = true; want false", kind)
		}
	}

	liveKinds := []string{
		ThreadLiveKindDelta,
		ThreadLiveKindPresence,
	}
	for _, kind := range liveKinds {
		if !ValidThreadLiveKind(kind) {
			t.Errorf("ValidThreadLiveKind(%q) = false; want true", kind)
		}
		if ValidThreadKind(kind) {
			t.Errorf("ValidThreadKind(%q) = true; want false", kind)
		}
	}

	for _, bad := range []string{"", "CHAT", "unknown", "frame", "live"} {
		if ValidThreadKind(bad) {
			t.Errorf("ValidThreadKind(%q) = true; want false", bad)
		}
		if ValidThreadLiveKind(bad) {
			t.Errorf("ValidThreadLiveKind(%q) = true; want false", bad)
		}
	}
}

func TestThreadKVURIAndArchiveRef(t *testing.T) {
	digest := strings.Repeat("a1b2c3d4", 8)
	canonicalKey := KVKeyPrefix + digest
	wantURI := ThreadKVURIPrefix + digest
	wantRef := ThreadArchiveRefKVPrefix + digest

	uri, ok := KVURIForKey(canonicalKey)
	if !ok || uri != wantURI {
		t.Fatalf("KVURIForKey(%q) = (%q, %v); want (%q, true)", canonicalKey, uri, ok, wantURI)
	}
	gotKey, ok := KVKeyFromURI(uri)
	if !ok || gotKey != canonicalKey {
		t.Fatalf("KVKeyFromURI(%q) = (%q, %v); want (%q, true)", uri, gotKey, ok, canonicalKey)
	}

	ref, ok := FormatThreadArchiveRef(canonicalKey)
	if !ok || ref != wantRef {
		t.Fatalf("FormatThreadArchiveRef(%q) = (%q, %v); want (%q, true)", canonicalKey, ref, ok, wantRef)
	}
	gotKey, ok = ParseThreadArchiveRef(ref)
	if !ok || gotKey != canonicalKey {
		t.Fatalf("ParseThreadArchiveRef(%q) = (%q, %v); want (%q, true)", ref, gotKey, ok, canonicalKey)
	}

	upperDigest := strings.ToUpper(digest)
	for _, badKey := range []string{
		"",
		KVKeyPrefix + upperDigest,
		KVKeyPrefix + digest[:63],
		KVKeyPrefix + digest + "0",
		ThreadKVURIPrefix + digest,
		"kv:sha256:" + strings.Repeat("g", 64),
	} {
		if got, ok := KVURIForKey(badKey); ok {
			t.Errorf("KVURIForKey(%q) = (%q, true); want false", badKey, got)
		}
		if got, ok := FormatThreadArchiveRef(badKey); ok {
			t.Errorf("FormatThreadArchiveRef(%q) = (%q, true); want false", badKey, got)
		}
	}

	for _, badURI := range []string{
		"",
		canonicalKey,
		ThreadKVURIPrefix + upperDigest,
		ThreadKVURIPrefix + digest[:63],
		ThreadKVURIPrefix + digest + "0",
		"http://sha256:" + digest,
	} {
		if got, ok := KVKeyFromURI(badURI); ok {
			t.Errorf("KVKeyFromURI(%q) = (%q, true); want false", badURI, got)
		}
	}

	for _, badRef := range []string{
		"",
		wantURI,
		ThreadArchiveRefPrefix + canonicalKey, // strict: requires kv://sha256:
		ThreadArchiveRefKVPrefix + upperDigest,
		ThreadArchiveRefKVPrefix + digest[:63],
		"archive:" + wantURI,
	} {
		if got, ok := ParseThreadArchiveRef(badRef); ok {
			t.Errorf("ParseThreadArchiveRef(%q) = (%q, true); want false", badRef, got)
		}
	}
}

func TestParseKVRefAndNormalizeKVURI(t *testing.T) {
	const digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	const canonicalKey = "kv:sha256:" + digest
	const canonicalURI = "kv://sha256:" + digest
	const legacyDouble = "kv://kv:sha256:" + digest

	for _, input := range []string{canonicalURI, canonicalKey, legacyDouble, "  " + legacyDouble + "  "} {
		gotKey, gotURI, ok := ParseKVRef(input)
		if !ok || gotKey != canonicalKey || gotURI != canonicalURI {
			t.Fatalf("ParseKVRef(%q) = (%q, %q, %v); want (%q, %q, true)", input, gotKey, gotURI, ok, canonicalKey, canonicalURI)
		}
		if got := NormalizeKVURI(input); got != canonicalURI {
			t.Fatalf("NormalizeKVURI(%q) = %q; want %q", input, got, canonicalURI)
		}
	}
	if got := NormalizeKVURI("branch://work/task-1"); got != "branch://work/task-1" {
		t.Fatalf("NormalizeKVURI(branch ref) = %q; want unchanged", got)
	}
	for _, bad := range []string{"", "kv://sha256:short", "kv://kv:sha256:short", "kv:sha256:" + strings.ToUpper(digest), "http://example.com"} {
		if _, _, ok := ParseKVRef(bad); ok {
			t.Fatalf("ParseKVRef(%q) = ok; want false", bad)
		}
	}
}

func TestTaskReplyResultOptionalExecutionID(t *testing.T) {
	if err := (TaskReplyResult{LifecycleVersion: 3, QuestionVersion: 2}).Validate(); err != nil {
		t.Fatalf("TaskReplyResult without ExecutionID failed Validate: %v", err)
	}
	if err := (TaskReplyResult{ExecutionID: "exec-1", LifecycleVersion: 3, QuestionVersion: 2}).Validate(); err != nil {
		t.Fatalf("TaskReplyResult with ExecutionID failed Validate: %v", err)
	}
	if err := (TaskReplyResult{ExecutionID: "bad id!", LifecycleVersion: 3, QuestionVersion: 2}).Validate(); err == nil {
		t.Fatal("TaskReplyResult with invalid ExecutionID unexpectedly passed Validate")
	}
}

func TestThreadPublishRequestValidate(t *testing.T) {
	req := ThreadPublishRequest{
		ID:       "msg-1",
		Kind:     ThreadKindChat,
		Mentions: []string{"human/alice"},
		Body:     "hello world",
		Refs:     []string{"kv://sha256:" + strings.Repeat("0", 64)},
		Meta:     map[string]string{"source": "cli"},
	}
	if err := req.Validate(false); err != nil {
		t.Fatalf("durable request Validate(false): %v", err)
	}
	if err := req.Validate(true); err == nil {
		t.Fatalf("durable request Validate(true) succeeded; want error")
	}

	liveReq := ThreadPublishRequest{
		Kind: ThreadLiveKindDelta,
		Body: "token",
		Meta: map[string]string{"step": "1"},
	}
	if err := liveReq.Validate(true); err != nil {
		t.Fatalf("live request Validate(true): %v", err)
	}
	if err := liveReq.Validate(false); err == nil {
		t.Fatalf("live request Validate(false) succeeded; want error")
	}

	// Ephemeral publish must reject ID, Mentions, and Refs.
	withID := liveReq
	withID.ID = "live-1"
	if err := withID.Validate(true); err == nil {
		t.Errorf("ephemeral with ID succeeded; want error")
	}
	withMentions := liveReq
	withMentions.Mentions = []string{"human/alice"}
	if err := withMentions.Validate(true); err == nil {
		t.Errorf("ephemeral with Mentions succeeded; want error")
	}
	withRefs := liveReq
	withRefs.Refs = []string{"ref-1"}
	if err := withRefs.Validate(true); err == nil {
		t.Errorf("ephemeral with Refs succeeded; want error")
	}

	// Body exact boundary vs 1 byte over.
	maxBodyReq := ThreadPublishRequest{
		Kind: ThreadKindAgent,
		Body: strings.Repeat("b", ThreadMaxBodyBytes),
	}
	if err := maxBodyReq.Validate(false); err != nil {
		t.Fatalf("exact ThreadMaxBodyBytes failed: %v", err)
	}
	overBodyReq := maxBodyReq
	overBodyReq.Body = strings.Repeat("b", ThreadMaxBodyBytes+1)
	assertAPIInvalid(t, overBodyReq.Validate(false))

	// Ephemeral live serialized size exact boundary vs 1 byte over.
	baseLive := ThreadPublishRequest{Kind: ThreadLiveKindDelta, Body: ""}
	baseLiveJSON, err := json.Marshal(baseLive)
	if err != nil {
		t.Fatalf("marshal base live: %v", err)
	}
	// Adding non-empty body adds `,"body":""` (10 bytes) plus len(body).
	emptyWithBodyJSON, err := json.Marshal(ThreadPublishRequest{Kind: ThreadLiveKindDelta, Body: "x"})
	if err != nil {
		t.Fatalf("marshal x live: %v", err)
	}
	_ = baseLiveJSON
	liveBodyLen := ThreadMaxLiveBytes - (len(emptyWithBodyJSON) - 1)
	exactLive := ThreadPublishRequest{Kind: ThreadLiveKindDelta, Body: strings.Repeat("x", liveBodyLen)}
	if raw, _ := json.Marshal(exactLive); len(raw) != ThreadMaxLiveBytes {
		t.Fatalf("test setup error: live json len = %d; want %d", len(raw), ThreadMaxLiveBytes)
	}
	if err := exactLive.Validate(true); err != nil {
		t.Fatalf("exact ThreadMaxLiveBytes failed: %v", err)
	}
	overLive := ThreadPublishRequest{Kind: ThreadLiveKindDelta, Body: strings.Repeat("x", liveBodyLen+1)}
	assertAPIInvalid(t, overLive.Validate(true))

	// Durable serialized frame size exact boundary vs 1 byte over.
	// Use 48 KiB body + refs + meta to reach exact 64 KiB serialized payload.
	refs := make([]string, ThreadMaxRefs)
	for i := range refs {
		refs[i] = strings.Repeat("r", ThreadMaxRefBytes)
	}
	meta := make(map[string]string, ThreadMaxMetaEntries)
	for i := range ThreadMaxMetaEntries {
		meta[fmt.Sprintf("k%02d", i)] = strings.Repeat("v", ThreadMaxMetaValueBytes)
	}
	baseFrameReq := ThreadPublishRequest{
		Kind: ThreadKindDiff,
		Refs: refs,
		Meta: meta,
		Body: "x",
	}
	baseFrameJSON, err := json.Marshal(baseFrameReq)
	if err != nil {
		t.Fatalf("marshal base frame req: %v", err)
	}
	bodyFill := ThreadMaxFrameBytes - (len(baseFrameJSON) - 1)
	if bodyFill <= 0 || bodyFill > ThreadMaxBodyBytes {
		t.Fatalf("test setup error: bodyFill=%d out of range", bodyFill)
	}
	exactFrameReq := baseFrameReq
	exactFrameReq.Body = strings.Repeat("x", bodyFill)
	if raw, _ := json.Marshal(exactFrameReq); len(raw) != ThreadMaxFrameBytes {
		t.Fatalf("test setup error: frame req json len = %d; want %d", len(raw), ThreadMaxFrameBytes)
	}
	if err := exactFrameReq.Validate(false); err != nil {
		t.Fatalf("exact ThreadMaxFrameBytes failed: %v", err)
	}
	overFrameReq := baseFrameReq
	overFrameReq.Body = strings.Repeat("x", bodyFill+1)
	assertAPIInvalid(t, overFrameReq.Validate(false))
}

func TestThreadFrameAndLiveFrameValidationBounds(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)

	validFrame := ThreadFrame{
		ID:       strings.Repeat("i", ThreadMaxIDBytes),
		Seq:      1,
		TS:       now,
		Kind:     ThreadKindDecision,
		Author:   strings.Repeat("a", ThreadMaxAuthorBytes),
		Mentions: makeRepeated(ThreadMaxMentions, strings.Repeat("m", ThreadMaxMentionBytes)),
		Body:     "ok",
		Refs:     makeRepeated(ThreadMaxRefs, strings.Repeat("r", ThreadMaxRefBytes)),
		Meta:     makeMetaMap(ThreadMaxMetaEntries, ThreadMaxMetaKeyBytes, ThreadMaxMetaValueBytes),
	}
	if err := validFrame.Validate(); err != nil {
		t.Fatalf("valid max-bounds frame failed: %v", err)
	}

	// Test each bound 1 over.
	badIDLen := validFrame
	badIDLen.ID = strings.Repeat("i", ThreadMaxIDBytes+1)
	assertAPIInvalid(t, badIDLen.Validate())

	badIDEmpty := validFrame
	badIDEmpty.ID = ""
	assertAPIInvalid(t, badIDEmpty.Validate())

	badIDSpace := validFrame
	badIDSpace.ID = "bad id"
	assertAPIInvalid(t, badIDSpace.Validate())

	badSeq := validFrame
	badSeq.Seq = 0
	assertAPIInvalid(t, badSeq.Validate())

	badTS := validFrame
	badTS.TS = time.Time{}
	assertAPIInvalid(t, badTS.Validate())

	badAuthorLen := validFrame
	badAuthorLen.Author = strings.Repeat("a", ThreadMaxAuthorBytes+1)
	assertAPIInvalid(t, badAuthorLen.Validate())

	badAuthorSpace := validFrame
	badAuthorSpace.Author = "human/a b"
	assertAPIInvalid(t, badAuthorSpace.Validate())

	badMentionsCount := validFrame
	badMentionsCount.Mentions = makeRepeated(ThreadMaxMentions+1, "m")
	assertAPIInvalid(t, badMentionsCount.Validate())

	badMentionEmpty := validFrame
	badMentionEmpty.Mentions = []string{""}
	assertAPIInvalid(t, badMentionEmpty.Validate())

	badMentionLen := validFrame
	badMentionLen.Mentions = []string{strings.Repeat("m", ThreadMaxMentionBytes+1)}
	assertAPIInvalid(t, badMentionLen.Validate())

	badRefsCount := validFrame
	badRefsCount.Refs = makeRepeated(ThreadMaxRefs+1, "r")
	assertAPIInvalid(t, badRefsCount.Validate())

	badRefEmpty := validFrame
	badRefEmpty.Refs = []string{""}
	assertAPIInvalid(t, badRefEmpty.Validate())

	badRefLen := validFrame
	badRefLen.Refs = []string{strings.Repeat("r", ThreadMaxRefBytes+1)}
	assertAPIInvalid(t, badRefLen.Validate())

	badMetaCount := validFrame
	badMetaCount.Meta = makeMetaMap(ThreadMaxMetaEntries+1, 4, 4)
	assertAPIInvalid(t, badMetaCount.Validate())

	badMetaEmptyKey := validFrame
	badMetaEmptyKey.Meta = map[string]string{"": "v"}
	assertAPIInvalid(t, badMetaEmptyKey.Validate())

	badMetaKeyLen := validFrame
	badMetaKeyLen.Meta = map[string]string{strings.Repeat("k", ThreadMaxMetaKeyBytes+1): "v"}
	assertAPIInvalid(t, badMetaKeyLen.Validate())

	badMetaValLen := validFrame
	badMetaValLen.Meta = map[string]string{"k": strings.Repeat("v", ThreadMaxMetaValueBytes+1)}
	assertAPIInvalid(t, badMetaValLen.Validate())

	// UTF-8 and NUL byte rejections.
	invalidUTF8 := string([]byte{0xff, 0xfe})
	withNUL := "abc\x00def"
	for _, badStr := range []string{invalidUTF8, withNUL} {
		fBody := validFrame
		fBody.Body = badStr
		assertAPIInvalid(t, fBody.Validate())

		fMention := validFrame
		fMention.Mentions = []string{badStr}
		assertAPIInvalid(t, fMention.Validate())

		fRef := validFrame
		fRef.Refs = []string{badStr}
		assertAPIInvalid(t, fRef.Validate())

		fMetaKey := validFrame
		fMetaKey.Meta = map[string]string{badStr: "v"}
		assertAPIInvalid(t, fMetaKey.Validate())

		fMetaVal := validFrame
		fMetaVal.Meta = map[string]string{"k": badStr}
		assertAPIInvalid(t, fMetaVal.Validate())
	}

	// LiveFrame exact boundary and rejections.
	validLive := ThreadLiveFrame{
		TS:     now,
		Kind:   ThreadLiveKindPresence,
		Author: "human/alice",
		Body:   "typing",
		Meta:   map[string]string{"state": "active"},
	}
	if err := validLive.Validate(); err != nil {
		t.Fatalf("valid live frame failed: %v", err)
	}

	liveProbe := ThreadLiveFrame{TS: now, Kind: ThreadLiveKindDelta, Author: "execution/exec-1", Body: "x"}
	liveProbeJSON, err := json.Marshal(liveProbe)
	if err != nil {
		t.Fatalf("marshal live probe: %v", err)
	}
	exactLiveBody := ThreadMaxLiveBytes - (len(liveProbeJSON) - 1)
	liveExact := liveProbe
	liveExact.Body = strings.Repeat("x", exactLiveBody)
	if raw, _ := json.Marshal(liveExact); len(raw) != ThreadMaxLiveBytes {
		t.Fatalf("test setup error: live frame len=%d; want %d", len(raw), ThreadMaxLiveBytes)
	}
	if err := liveExact.Validate(); err != nil {
		t.Fatalf("exact ThreadMaxLiveBytes live frame failed: %v", err)
	}
	liveOver := liveProbe
	liveOver.Body = strings.Repeat("x", exactLiveBody+1)
	assertAPIInvalid(t, liveOver.Validate())

	liveZeroTS := validLive
	liveZeroTS.TS = time.Time{}
	assertAPIInvalid(t, liveZeroTS.Validate())

	liveBadKind := validLive
	liveBadKind.Kind = ThreadKindChat
	assertAPIInvalid(t, liveBadKind.Validate())

	liveBadAuthor := validLive
	liveBadAuthor.Author = ""
	assertAPIInvalid(t, liveBadAuthor.Validate())

	liveNUL := validLive
	liveNUL.Body = withNUL
	assertAPIInvalid(t, liveNUL.Validate())
}

func assertAPIInvalid(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected invalid_input error, got nil")
	}
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.Code != CodeInvalidInput {
		t.Fatalf("error = %v; want *api.Error with code %q", err, CodeInvalidInput)
	}
}

func makeRepeated(count int, value string) []string {
	out := make([]string, count)
	for i := range out {
		out[i] = value
	}
	return out
}

func makeMetaMap(entries, keyLen, valLen int) map[string]string {
	out := make(map[string]string, entries)
	val := strings.Repeat("v", valLen)
	for i := range entries {
		prefix := fmt.Sprintf("k%02d", i)
		key := prefix
		if keyLen > len(prefix) {
			key += strings.Repeat("k", keyLen-len(prefix))
		}
		out[key] = val
	}
	return out
}
