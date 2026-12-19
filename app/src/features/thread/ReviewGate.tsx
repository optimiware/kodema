import type { KodemaClient } from "@kodema/sdk";
import { useState } from "react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import type { WhoamiLike } from "@/lib/rbac";
import {
  reviewEligibility,
  withInboxObservation,
  type ReviewRequest,
} from "../inspector/inspectorHelpers";
import { resolveRequestAction, type RequestDecision } from "./threadActions";
import type { ActiveThreadState } from "./useActiveThread";

interface Props {
  client: KodemaClient;
  project: string | null;
  whoami?: WhoamiLike | null;
  active: ActiveThreadState;
  request: ReviewRequest;
  executionVersion?: number;
  refresh: () => void;
}

export function ReviewGate(props: Props) {
  const { active, whoami, project } = props;
  const request = withInboxObservation(props.request, active.inboxItems);
  const policy = reviewEligibility(
    active.threadDetail,
    request,
    whoami,
    project,
  );
  return (
    <DecisionForm
      key={`${policy.key}:${props.executionVersion ?? ""}`}
      {...props}
      request={request}
      policy={policy}
    />
  );
}

function DecisionForm({
  client,
  active,
  request,
  executionVersion,
  refresh,
  policy,
}: Props & {
  policy: ReturnType<typeof reviewEligibility>;
}) {
  const [note, setNote] = useState("");
  const [ack, setAck] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const disabled =
    busy || !policy.authorized || active.loading || Boolean(active.error);
  const canPass = policy.canPass || (policy.acknowledge && ack);
  async function decide(decision: RequestDecision) {
    if (
      disabled ||
      (decision === "pass" && !canPass) ||
      !request.execution_id ||
      !request.action_id
    )
      return;
    setBusy(true);
    setError("");
    try {
      await resolveRequestAction(client, {
        executionId: request.execution_id,
        actionId: request.action_id,
        expectedActionVersion: request.version,
        expectedExecutionVersion: executionVersion,
        decision,
        note,
        allowStale: policy.acknowledge && ack,
      });
    } catch (err) {
      setError(
        err instanceof Error ? err.message : "Failed to resolve request",
      );
    } finally {
      setAck(false);
      refresh();
      setBusy(false);
    }
  }
  return (
    <section
      aria-label="Pending decision"
      className="max-h-[35vh] shrink-0 space-y-1 overflow-auto break-all border border-amber-500/40 bg-card p-2 text-xs"
    >
      <strong>Pending decision · {request.assignment}</strong>
      <div>
        {request.execution_id} / {request.action_id} · version {request.version}
      </div>
      {request.subject?.fields?.map((f) => (
        <div className="whitespace-pre-wrap font-mono" key={f.name}>
          {f.name} ({f.kind}): {f.value}
        </div>
      ))}
      {policy.git && (
        <div>
          Current target base: {request.current_ref_commit ?? "not reported"}
        </div>
      )}
      {policy.reason && <p role="status">Stale: {policy.reason}</p>}
      {!policy.authorized && (
        <p>Active assignment and matching authority required.</p>
      )}
      {policy.acknowledge && (
        <label>
          <input
            type="checkbox"
            checked={ack}
            disabled={disabled}
            onChange={(e) => setAck(e.target.checked)}
          />{" "}
          Acknowledge moved target for this approval
        </label>
      )}
      <Input
        aria-label="Decision note"
        placeholder="Decision note"
        value={note}
        disabled={disabled}
        onChange={(e) => setNote(e.target.value)}
      />
      <div className="flex flex-wrap gap-2">
        <Button
          size="sm"
          disabled={disabled || !canPass}
          onClick={() => void decide("pass")}
        >
          Approve
        </Button>
        <Button
          size="sm"
          disabled={disabled}
          onClick={() => void decide("revise")}
        >
          Revise
        </Button>
        <Button
          size="sm"
          disabled={disabled}
          onClick={() => void decide("fail")}
        >
          Reject
        </Button>
      </div>
      {error && <p role="alert">{error}</p>}
    </section>
  );
}
