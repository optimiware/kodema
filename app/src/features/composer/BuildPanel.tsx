import {
  KodemaApiError,
  type KodemaClient,
  type components,
} from "@kodema/sdk";
import { createContext, useContext, useEffect, useRef, useState } from "react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Textarea } from "@/components/ui/textarea";
import { BuildAttempt, type BuildTarget } from "../thread/threadActions";

export const CodingConfigEpoch = createContext(0);

export interface BuildPanelProps {
  client: KodemaClient;
  project: string;
  pipelines?: ReadonlyMap<string, string>;
  target: BuildTarget;
  disabled?: boolean;
  onBusyChange?: (busy: boolean) => void;
  refresh?: () => Promise<void>;
  onSuccess: (id: string) => void;
}

export function BuildPanel({
  client,
  project,
  pipelines,
  target,
  disabled,
  onBusyChange,
  refresh,
  onSuccess,
}: BuildPanelProps) {
  const epoch = useContext(CodingConfigEpoch);
  const [reload, setReload] = useState(0);
  const [config, setConfig] = useState<
    components["schemas"]["CodingDefaultsResult"] | null
  >();
  const [pipeline, setPipeline] = useState("");
  const [repository, setRepository] = useState("");
  const [ref, setRef] = useState("");
  const [instruction, setInstruction] = useState("");
  const [references, setReferences] = useState("");
  const [replace, setReplace] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [attempt] = useState(() => new BuildAttempt());
  const mounted = useRef(false);
  useEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
    };
  }, []);
  useEffect(() => {
    const controller = new AbortController();
    setConfig(undefined);
    client
      .get("/api/v1/projects/{project}/coding-defaults", {
        params: { path: { project } },
        signal: controller.signal,
      })
      .then((result) => {
        if (!controller.signal.aborted) setConfig(result);
      })
      .catch(() => {
        if (!controller.signal.aborted) setConfig(null);
      });
    return () => controller.abort();
  }, [client, project, epoch, reload]);

  const thread = "thread" in target ? target.thread : undefined;
  const defaults = config?.coding_defaults;
  const defaultId = defaults?.default_coding_pipeline_id;
  const missingOverride = Boolean(pipeline && !pipelines?.has(pipeline));
  const bound = Boolean(thread?.base_commit);
  const current =
    thread?.state === "open" ? thread.current_execution : undefined;
  const sameDonePipeline =
    thread?.state === "done" &&
    (pipeline || defaultId) === thread.selected_pipeline;
  const guard = JSON.stringify([
    current,
    thread?.lifecycle_version,
    thread?.work_revision,
    thread?.work_commit,
  ]);
  const supersede = Boolean(current && replace === guard);
  const blocked =
    disabled ||
    busy ||
    config === undefined ||
    missingOverride ||
    sameDonePipeline ||
    !(pipeline || defaultId) ||
    !instruction.trim() ||
    ("create" in target && !target.create.title.trim()) ||
    Boolean(
      thread?.writer_execution_id &&
      (!supersede || thread.writer_execution_id !== current),
    );

  async function submit() {
    if (blocked) return;
    setBusy(true);
    onBusyChange?.(true);
    setError("");
    try {
      const id = await attempt.submit(
        client,
        "thread" in target ? { ...target, supersede } : target,
        {
          instruction,
          references: references.split(/\s+/).filter(Boolean),
          ...(pipeline && { pipeline_id: pipeline }),
          ...(!bound && repository && { repository_resource_id: repository }),
          ...(!bound && ref && { target_ref: ref }),
        },
      );
      if (mounted.current) onSuccess(id);
    } catch (err) {
      if (!mounted.current) return;
      let message = err instanceof Error ? err.message : "Admission failed";
      if (err instanceof KodemaApiError) {
        const d = err.details;
        message = [err.code, d?.reason, d?.field, message]
          .filter(Boolean)
          .join(" · ");
        if (err.status === 409 || err.status === 412) {
          attempt.reset();
          setReplace("");
          message += " Review refreshed state before resubmitting.";
        }
        if (d?.observed_work_commit !== undefined) {
          message += ` ${d.work_ref}: recorded ${d.recorded_work_commit ?? "unknown"}, observed ${d.observed_work_commit || "absent"}.`;
        }
        setReload((n) => n + 1);
        await refresh?.();
      }
      setError(message);
    } finally {
      setBusy(false);
      if (mounted.current) onBusyChange?.(false);
    }
  }

  return (
    <fieldset
      disabled={busy}
      className="min-w-0 space-y-2 break-all p-2 text-xs"
    >
      <legend>Build · governed execution</legend>
      <div aria-live="polite">
        Candidate r{thread?.work_revision ?? 0}: {thread?.work_commit ?? "none"}{" "}
        {thread && `· lifecycle ${thread.lifecycle_version}`}
      </div>
      <label className="block">
        Coding pipeline · this Build only
        <select
          className="block w-full border bg-background p-1"
          value={pipeline}
          onChange={(e) => setPipeline(e.target.value)}
        >
          <option value="">
            Project default:{" "}
            {defaultId ?? (config === undefined ? "loading…" : "unavailable")}
          </option>
          {missingOverride && (
            <option value={pipeline}>
              Unavailable: {pipeline} · choose another producer
            </option>
          )}
          {Array.from(pipelines ?? []).map(([id, name]) => (
            <option key={id} value={id}>
              {name} ({id})
            </option>
          ))}
        </select>
      </label>
      {sameDonePipeline && (
        <p role="status">
          Choose a different coding pipeline to reopen this completed thread.
        </p>
      )}
      {!defaultId && config !== undefined && (
        <p>
          {config === null
            ? "Could not read coding defaults."
            : "No coding default."}{" "}
          Choose a revision producer or ask an admin to set project coding
          defaults.{" "}
          <button
            type="button"
            className="underline"
            onClick={() => setReload((n) => n + 1)}
          >
            Reload defaults
          </button>
        </p>
      )}
      {bound ? (
        <p>
          {thread?.repository} → {thread?.target_ref}
        </p>
      ) : (
        <details>
          <summary>First Build · repository and target</summary>
          <label>
            Repository resource ID
            <Input
              placeholder={
                defaults?.default_repository_resource_id ??
                "Sole eligible Git binding"
              }
              value={repository}
              onChange={(e) => setRepository(e.target.value)}
            />
          </label>
          <label>
            Target ref
            <Input
              placeholder={
                defaults?.default_target_ref ?? "Binding default · refs/heads/…"
              }
              value={ref}
              onChange={(e) => setRef(e.target.value)}
            />
          </label>
        </details>
      )}
      <label className="block">
        Build instruction
        <Textarea
          rows={2}
          value={instruction}
          onChange={(e) => setInstruction(e.target.value)}
        />
      </label>
      <label className="block">
        KV references (ordered, space separated)
        <Input
          value={references}
          onChange={(e) => setReferences(e.target.value)}
          placeholder="kv:sha256:…"
        />
      </label>
      {thread?.writer_execution_id &&
        thread.writer_execution_id !== current && (
          <p>
            Wait for writer {thread.writer_execution_id} to stop before starting
            another Build.
          </p>
        )}
      {current && (
        <label className="block">
          <input
            type="checkbox"
            checked={supersede}
            onChange={(e) => setReplace(e.target.checked ? guard : "")}
          />{" "}
          Supersede current run {current} and restart with this Build
        </label>
      )}
      {error && (
        <p role="alert">
          {error}{" "}
          <a
            className="underline"
            target="_blank"
            rel="noreferrer"
            href="https://github.com/optimiware/kodema/blob/devel/docs/runbooks/managed-receive.md#recovering-drift-after-an-interrupted-push"
          >
            Recover drift: inspect, adopt or reset
          </a>
        </p>
      )}
      <Button
        type="button"
        size="sm"
        disabled={blocked}
        onClick={() => void submit()}
      >
        {supersede
          ? "Supersede & Build"
          : thread
            ? "Submit Build"
            : "Create & Build"}
      </Button>
    </fieldset>
  );
}
