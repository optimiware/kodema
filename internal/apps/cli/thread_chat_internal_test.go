package cli

import (
	"fmt"
	"io"
	"testing"

	"github.com/optimiware/kodema/api"
)

func TestChatSessionRecentTerminalBounded(t *testing.T) {
	session := newChatSession("task-1", "proj-1", "", "chat", "", "", "", api.ThreadReadResult{
		ThreadID: "task-1",
	})
	total := maxRecentTerminalEntries + 250
	for i := 0; i < total; i++ {
		execID := fmt.Sprintf("exec-%04d", i)
		session.recordEvent(api.StreamEvent{
			Type:      "execution.succeeded",
			SubjectID: execID,
		}, nil)
	}

	session.mu.Lock()
	gotLen := len(session.recentTerminal)
	orderLen := len(session.recentTerminalOrder)
	_, hasOldest := session.recentTerminal["exec-0000"]
	_, hasNewest := session.recentTerminal[fmt.Sprintf("exec-%04d", total-1)]
	session.mu.Unlock()

	if gotLen != maxRecentTerminalEntries || orderLen != maxRecentTerminalEntries {
		t.Fatalf("recentTerminal len=%d orderLen=%d; want %d", gotLen, orderLen, maxRecentTerminalEntries)
	}
	if hasOldest {
		t.Fatal("oldest execution was not evicted after exceeding maxRecentTerminalEntries")
	}
	if !hasNewest {
		t.Fatal("newest execution missing from recentTerminal")
	}
}

func TestChatSessionBeginTurnWaitStreamEndedAndFastQuestion(t *testing.T) {
	t.Run("stream_already_ended_returns_eof_without_wait_channel", func(t *testing.T) {
		session := newChatSession("task-1", "proj-1", "", "chat", "", "", "", api.ThreadReadResult{
			ThreadID: "task-1",
		})
		session.notifyStreamEnded(io.EOF)
		state, ch := session.beginTurnWait("exec-late")
		if state != "eof" || ch != nil {
			t.Fatalf("beginTurnWait = (%q, %v); want (\"eof\", nil)", state, ch)
		}
	})

	t.Run("cached_cancelled_with_task_question_returns_waiting", func(t *testing.T) {
		session := newChatSession("task-1", "proj-1", "", "chat", "", "", "", api.ThreadReadResult{
			ThreadID: "task-1",
		})
		session.recordEvent(api.StreamEvent{
			Type:      "thread.question",
			SubjectID: "task-1",
		}, nil)
		session.recordEvent(api.StreamEvent{
			Type:      "execution.cancelled",
			SubjectID: "exec-q",
		}, nil)
		state, ch := session.beginTurnWait("exec-q")
		if state != "waiting" || ch != nil {
			t.Fatalf("beginTurnWait = (%q, %v); want (\"waiting\", nil)", state, ch)
		}
	})
}
