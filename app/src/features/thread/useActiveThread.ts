import {
  KodemaApiError,
  type KodemaClient,
  type StreamEvent,
  type components,
} from "@kodema/sdk";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { shouldRefreshInspectorForProjectEvent } from "@/features/inspector/inspectorHelpers";

export type ThreadReadResult = components["schemas"]["ThreadReadResult"];
export type InboxItem = components["schemas"]["InboxItem"];

export interface UseActiveThreadOptions {
  client: KodemaClient;
  connected: boolean;
  projectId: string | null;
  threadId: string | null;
  refreshNonce?: number;
}

export interface ActiveThreadState {
  threadDetail: ThreadReadResult | null;
  inboxItems: InboxItem[];
  loading: boolean;
  error: string | null;
  refresh: () => Promise<void>;
  invalidate: (event: StreamEvent) => void;
}

function formatError(err: unknown): string {
  if (err instanceof KodemaApiError) {
    return `${err.status} ${err.code}: ${err.message}`;
  }
  if (err instanceof Error) {
    return err.message;
  }
  return "Failed to load thread";
}

function filterInboxItemsForThread(
  items: readonly InboxItem[],
  threadId: string,
  currentExecutionId?: string,
): InboxItem[] {
  const execId = currentExecutionId?.trim() || "";
  return items.filter((item) => {
    const itemThreadId = item.thread_id?.trim() || "";
    if (itemThreadId === threadId) {
      return true;
    }
    const itemExecId = item.execution_id?.trim() || "";
    return Boolean(execId && itemExecId && itemExecId === execId);
  });
}

/**
 * Shared active-thread data hook invoked in `App.tsx` so `ThreadRoom` and
 * `InspectorDrawer` share one `ThreadReadResult` + matching `InboxItem[]`
 * data source without duplicate network fetches.
 */
export function useActiveThread({
  client,
  connected,
  projectId,
  threadId,
  refreshNonce = 0,
}: UseActiveThreadOptions): ActiveThreadState {
  const [threadDetail, setThreadDetail] = useState<ThreadReadResult | null>(
    null,
  );
  const [inboxItems, setInboxItems] = useState<InboxItem[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const reqIdRef = useRef(0);
  const scope = useMemo(
    () => ({ client, connected, projectId, threadId }),
    [client, connected, projectId, threadId],
  );
  const activeScope = useRef(scope);
  activeScope.current = scope;
  const loadedScope = useRef<typeof scope | null>(null);
  const abortRef = useRef<AbortController | null>(null);
  const threadDetailRef = useRef<ThreadReadResult | null>(null);
  threadDetailRef.current = threadDetail;
  const sseTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  const clearSseTimer = useCallback(() => {
    if (sseTimerRef.current !== null) {
      clearTimeout(sseTimerRef.current);
      sseTimerRef.current = null;
    }
  }, []);

  useEffect(() => {
    return () => {
      clearSseTimer();
      abortRef.current?.abort();
    };
  }, [clearSseTimer]);

  const fetchActiveThread = useCallback(async () => {
    if (scope !== activeScope.current) return;
    abortRef.current?.abort();
    const requestId = ++reqIdRef.current;

    if (!connected || !projectId || !threadId) {
      setThreadDetail(null);
      setInboxItems([]);
      setError(null);
      setLoading(false);
      return;
    }

    const controller = new AbortController();
    abortRef.current = controller;
    setLoading(true);
    setError(null);

    try {
      const [detail, allInbox] = await Promise.all([
        client.get("/api/v1/threads/{thread}", {
          params: { path: { thread: threadId } },
          signal: controller.signal,
        }),
        client
          .get("/api/v1/projects/{project}/inbox", {
            params: { path: { project: projectId } },
            signal: controller.signal,
          })
          .then((res) => res.items ?? [])
          .catch((): InboxItem[] => []),
      ]);

      if (requestId !== reqIdRef.current || controller.signal.aborted) {
        return;
      }

      if (detail.thread_id !== threadId)
        throw new Error("Thread scope changed");
      loadedScope.current = scope;
      setThreadDetail(detail);
      setInboxItems(
        filterInboxItemsForThread(allInbox, threadId, detail.current_execution),
      );
    } catch (err) {
      if (requestId !== reqIdRef.current || controller.signal.aborted) {
        return;
      }
      setError(formatError(err));
    } finally {
      if (requestId === reqIdRef.current) {
        setLoading(false);
      }
    }
  }, [client, connected, projectId, threadId, scope]);

  // Clear stale thread state immediately when switching threads or projects
  useEffect(() => {
    clearSseTimer();
    setThreadDetail(null);
    setInboxItems([]);
    setError(null);
    void fetchActiveThread();
  }, [fetchActiveThread, clearSseTimer]);

  const prevRefreshNonceRef = useRef(refreshNonce);

  // Refresh in-place when caller mutates task/request state
  useEffect(() => {
    if (refreshNonce === prevRefreshNonceRef.current) return;
    prevRefreshNonceRef.current = refreshNonce;
    void fetchActiveThread();
  }, [refreshNonce, fetchActiveThread]);

  // Process every notification before React can batch unrelated events together.
  const invalidate = useCallback(
    (event: StreamEvent) => {
      if (!connected || !projectId || !threadId) {
        return;
      }
      const plan = shouldRefreshInspectorForProjectEvent(event, {
        threadId,
        currentExecutionId: threadDetailRef.current?.current_execution ?? null,
        knownExecutionIds: threadDetailRef.current?.execution_history,
      });
      if (!plan.refreshTask) {
        return;
      }
      if (sseTimerRef.current !== null) return;
      sseTimerRef.current = setTimeout(() => {
        sseTimerRef.current = null;
        void fetchActiveThread();
      }, 150);
    },
    [connected, projectId, threadId, fetchActiveThread],
  );

  return {
    threadDetail: loadedScope.current === scope ? threadDetail : null,
    inboxItems: loadedScope.current === scope ? inboxItems : [],
    loading,
    error,
    invalidate,
    refresh: fetchActiveThread,
  };
}
