package thread

import (
	"encoding/json"
	"slices"

	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/fault"
)

// Thread conversation bound. Metadata bounds and parsing live in
// pipeline.ParseThreadMetadata; the conversation is the admitted message history
// snapshot.
const maxConversationBytes = 64 << 10

// emptyConversationJSON is the present conversation snapshot of a task-bound
// admission with zero messages. It is the valid JSON empty array, the same
// encoding a non-empty conversation uses (a JSON array of messages), so a
// workload can parse /kodema/thread.json. It is non-nil: presence is distinct
// from the nil thread-free case, which materializes no file.
const emptyConversationJSON = "[]"

// parseMetadata validates and parses one opaque task metadata object through
// the shared pipeline.ParseThreadMetadata decoder.
func parseMetadata(raw []byte) (map[string]string, error) {
	return pipeline.ParseThreadMetadata(raw)
}

// marshalMetadata re-encodes stored metadata for a fresh admission. Metadata is
// never interpreted, so the canonical object bytes are the only requirement.
func marshalMetadata(metadata map[string]string) []byte {
	if len(metadata) == 0 {
		return nil
	}
	encoded, err := json.Marshal(metadata)
	if err != nil {
		return nil
	}
	return encoded
}

// conversationBytes builds the admitted conversation snapshot from the stored
// messages plus any additional messages committed in the same operation (such
// as a reply's answer and, if not already persisted in messages, the answered
// question). Every caller is a task-bound admission, so a zero-message combined
// conversation is the present JSON empty array (non-nil, "[]"), never nil: nil
// is reserved for a thread-free execution, and a task-bound run with nil bytes
// materializes no /kodema/thread.json while KODEMA_THREAD is still set. The empty
// array keeps the file valid JSON and consistent with the non-empty
// message-array encoding.
func conversationBytes(messages []Message, additions ...*Message) ([]byte, error) {
	combined := append([]Message(nil), messages...)
	for _, addition := range additions {
		if addition != nil {
			combined = append(combined, *addition)
		}
	}
	if len(combined) == 0 {
		return []byte(emptyConversationJSON), nil
	}
	encoded, err := json.Marshal(combined)
	if err != nil {
		return nil, fault.Wrap(fault.InternalFailure, "task conversation cannot be encoded", err)
	}
	if len(encoded) <= maxConversationBytes {
		return encoded, nil
	}

	// Keep the newest suffix of messages that fits within maxConversationBytes
	// so large thread rooms never brick thread.start, thread.restart, or
	// thread.reply admission.
	return boundedConversationBytes(combined)
}

func boundedConversationBytes(combined []Message) ([]byte, error) {
	// Accumulate marshaled elements from newest to oldest until the next older
	// element would push the JSON array over maxConversationBytes.
	kept := make([][]byte, 0, len(combined))
	totalBytes := 2 // "[]"
	for i := len(combined) - 1; i >= 0; i-- {
		elem, err := json.Marshal(combined[i])
		if err != nil {
			return nil, fault.Wrap(fault.InternalFailure, "thread conversation cannot be encoded", err)
		}
		extra := len(elem)
		if len(kept) > 0 {
			extra++ // comma separator
		}
		if totalBytes+extra > maxConversationBytes {
			break
		}
		kept = append(kept, elem)
		totalBytes += extra
	}

	if len(kept) == 0 {
		// Even the newest single message exceeded maxConversationBytes (e.g. a
		// 48 KiB frame with JSON escaping). Truncate its Body (and References
		// only if still over budget) so the newest message still fits.
		newest := combined[len(combined)-1]
		newest.References = append([]string(nil), newest.References...)
		trimmed, err := fitSingleConversationMessage(newest)
		if err != nil {
			return nil, err
		}
		return trimmed, nil
	}

	// Reverse kept elements back into chronological order and assemble JSON.
	out := make([]byte, 0, totalBytes)
	out = append(out, '[')
	for i := len(kept) - 1; i >= 0; i-- {
		if i < len(kept)-1 {
			out = append(out, ',')
		}
		out = append(out, kept[i]...)
	}
	out = append(out, ']')
	return out, nil
}

func fitSingleConversationMessage(msg Message) ([]byte, error) {
	// Binary search the longest UTF-8-valid prefix of msg.Body that fits within
	// maxConversationBytes when marshaled as a 1-element JSON array.
	marshalOne := func(candidate Message) ([]byte, error) {
		encoded, err := json.Marshal([]Message{candidate})
		if err != nil {
			return nil, fault.Wrap(fault.InternalFailure, "thread conversation cannot be encoded", err)
		}
		return encoded, nil
	}

	// First check if trimming References is needed even with an empty Body.
	probe := msg
	probe.Body = ""
	emptyBodyEncoded, err := marshalOne(probe)
	if err != nil {
		return nil, err
	}
	for len(emptyBodyEncoded) > maxConversationBytes && len(probe.References) > 0 {
		probe.References = probe.References[:len(probe.References)-1]
		emptyBodyEncoded, err = marshalOne(probe)
		if err != nil {
			return nil, err
		}
	}
	if len(emptyBodyEncoded) > maxConversationBytes {
		return []byte(emptyConversationJSON), nil
	}
	msg.References = probe.References

	lo, hi := 0, len(msg.Body)
	best := emptyBodyEncoded
	for lo <= hi {
		mid := lo + (hi-lo)/2
		candidate := msg
		candidate.Body = truncateEventUTF8(msg.Body, mid)
		encoded, err := marshalOne(candidate)
		if err != nil {
			return nil, err
		}
		if len(encoded) <= maxConversationBytes {
			best = encoded
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}
	return best, nil
}

// questionMessage projects an outstanding question into its durable
// conversation message representation, preserving author, timestamp, body and
// durable references.
func questionMessage(question *Question) *Message {
	if question == nil || question.Body == "" {
		return nil
	}
	return &Message{
		Author:     question.AskedBy,
		At:         question.At,
		Body:       question.Body,
		References: cloneStrings(question.References),
	}
}

// insertMessageChronologically returns a copy of messages with addition
// inserted at its chronological position by timestamp (after any existing
// messages at or before addition.At), keeping legacy backfilled questions
// aligned with thread.read/thread.history ordering even when comments arrived
// while the task was waiting.
func insertMessageChronologically(messages []Message, addition *Message) []Message {
	if addition == nil {
		return messages
	}
	index := len(messages)
	for i, message := range messages {
		if message.At.After(addition.At) {
			index = i
			break
		}
	}
	out := make([]Message, 0, len(messages)+1)
	out = append(out, messages[:index]...)
	out = append(out, *addition)
	out = append(out, messages[index:]...)
	return out
}

// messagesContainQuestion reports whether the task's conversation messages
// (from thread_messages or the live ThreadBus snapshot) already contain the
// durable message recorded for question.
func messagesContainQuestion(messages []Message, question *Question) bool {
	if question == nil {
		return false
	}
	wantRefs := normalizeTaskReferences(question.References)
	for _, message := range messages {
		if message.Author == question.AskedBy &&
			message.Body == question.Body &&
			(slices.Equal(message.References, question.References) || slices.Equal(normalizeTaskReferences(message.References), wantRefs)) {
			return true
		}
	}
	return false
}
