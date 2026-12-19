import type { CandidateCheck, ExecutionWorkOrder, TurnView } from "@kodema/sdk";
import { currentCheck } from "./threadState";
import type { ThreadReadResult } from "./useActiveThread";

export function WorkOrder({ order }: { order?: ExecutionWorkOrder }) {
  if (order?.version !== 2) return null;
  return (
    <details className="break-all text-xs">
      <summary>
        {order.intent} · admitted r{order.work_revision} ·{" "}
        {order.checkout_commit}
      </summary>
      <div>
        {order.repository} → {order.target_ref}
      </div>
      <div>
        Base: {order.base_commit} · work: {order.work_ref}
      </div>
      {order.expected_base && (
        <div>Expected target base: {order.expected_base}</div>
      )}
      {order.instruction && (
        <p className="whitespace-pre-wrap">Instruction: {order.instruction}</p>
      )}
      {order.handoff_answer && (
        <p className="whitespace-pre-wrap">Handoff: {order.handoff_answer}</p>
      )}
      {order.references?.map((ref, i) => (
        <div key={i}>
          Reference {i + 1}: {ref}
        </div>
      ))}
      <details>
        <summary>Full WorkOrder</summary>
        <pre className="whitespace-pre-wrap">
          {JSON.stringify(order, null, 2)}
        </pre>
      </details>
    </details>
  );
}

export function TurnPin({ turn }: { turn: TurnView }) {
  return (
    <span className="break-all font-mono">
      Explore · {turn.pinned_context?.checkout_commit ?? "no coding pin"}
    </span>
  );
}

function Check({ check: c }: { check: CandidateCheck }) {
  return (
    <li>
      {c.kind} · {c.execution_id}/{c.action_name}: {c.status || "missing"}
      {c.stale_reason && ` · ${c.stale_reason}`}
      {c.reviewed_candidate && <div>Reviewed: {c.reviewed_candidate}</div>}
      {c.applied_candidate && <div>Applied: {c.applied_candidate}</div>}
    </li>
  );
}

export function Changes({
  thread: t,
  inspect,
  summary,
}: {
  thread: ThreadReadResult;
  inspect: (id: string) => void;
  summary: (uri: string) => void;
}) {
  if (!t.base_commit && !t.writer_execution_id) return null;
  const checks = (t.checks ?? []).filter((c) => currentCheck(t, c));
  const historical = (t.checks ?? []).filter((c) => !currentCheck(t, c));
  return (
    <section
      aria-label="Current changes"
      className="max-h-[24vh] shrink-0 overflow-auto break-all border-b bg-muted/20 px-3 py-2 text-xs"
    >
      {t.base_commit && (
        <strong>
          Current changes · r{t.work_revision} ·{" "}
          {t.work_commit ?? "not published"}
        </strong>
      )}
      {t.work_execution_id && (
        <button
          className="mx-2 underline"
          onClick={() => inspect(t.work_execution_id!)}
        >
          Producer {t.work_execution_id}/{t.work_action_name}
        </button>
      )}
      {t.work_origin === "adoption" && ` Adopted by ${t.work_actor?.id}`}
      {t.summary_ref && (
        <button className="underline" onClick={() => summary(t.summary_ref!)}>
          View summary
        </button>
      )}
      <div>Active writer: {t.writer_execution_id ?? "none"}</div>
      {t.base_commit && (
        <>
          {checks.length ? (
            <ul>
              {checks.map((c, i) => (
                <Check key={i} check={c} />
              ))}
            </ul>
          ) : (
            "No current check evidence"
          )}
          <details>
            <summary>
              Repository and history ({historical.length} historical checks)
            </summary>
            {t.repository} · {t.repository_resource_id} v
            {t.repository_binding_version} → {t.target_ref}
            <div>
              Base: {t.base_commit} · work: {t.work_ref}{" "}
              {t.work_ref_unborn && "(unborn)"}
            </div>
            <ul>
              {historical.map((c, i) => (
                <li key={i}>
                  Historical r{c.work_revision} · {c.work_commit}
                  <ul>
                    <Check check={c} />
                  </ul>
                </li>
              ))}
            </ul>
            {t.revisions?.map((change, i) => (
              <details key={i}>
                <summary>
                  {change.kind} · r{change.pin.work_revision} ·{" "}
                  {change.pin.work_commit ?? change.pin.checkout_commit}
                </summary>
                <pre className="whitespace-pre-wrap">
                  {JSON.stringify(change, null, 2)}
                </pre>
              </details>
            ))}
          </details>
        </>
      )}
    </section>
  );
}
