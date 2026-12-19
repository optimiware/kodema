import {
  KodemaApiError,
  type KodemaClient,
  type components,
} from "@kodema/sdk";
import { ChevronDown, ChevronRight, Loader2, Play, Plus } from "lucide-react";
import { useEffect, useState } from "react";
import { Button } from "@/components/ui/button";
import { BuildPanel } from "../composer/BuildPanel";
import { parsePipelineInputsText } from "@/features/inspector/inspectorHelpers";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { Textarea } from "@/components/ui/textarea";

type PipelineSummary = components["schemas"]["PipelineSummaryView"];

export interface NewThreadDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  client: KodemaClient;
  projectId: string | null;
  parentId?: string | null;
  parentTitle?: string | null;
  canCreateThread?: boolean;
  canBuild?: boolean;
  pipelines?: readonly PipelineSummary[];
  onCreated: (threadId: string) => void;
}

const NO_PIPELINE_VALUE = "__none__";

export function NewThreadDialog({
  open,
  onOpenChange,
  client,
  projectId,
  parentId = null,
  parentTitle = null,
  canCreateThread = true,
  canBuild = false,
  pipelines: pipelinesProp,
  onCreated,
}: NewThreadDialogProps) {
  const [title, setTitle] = useState("");
  const [build, setBuild] = useState(false);
  const [buildOpened, setBuildOpened] = useState(false);
  const [description, setDescription] = useState("");
  const [pipelineId, setPipelineId] = useState<string>(NO_PIPELINE_VALUE);
  const [startImmediately, setStartImmediately] = useState(false);
  const [showInputs, setShowInputs] = useState(false);
  const [inputsText, setInputsText] = useState("");
  const [fetchedPipelines, setFetchedPipelines] = useState<PipelineSummary[]>(
    [],
  );
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const pipelines = pipelinesProp ?? fetchedPipelines;

  useEffect(() => {
    if (!open || !projectId) {
      setBuild(false);
      setBuildOpened(false);
      return;
    }
    setError(null);
    if (pipelinesProp !== undefined) {
      return;
    }
    let active = true;
    const loadPipelines = async () => {
      try {
        const res = await client.get("/api/v1/projects/{project}/pipelines", {
          params: { path: { project: projectId } },
        });
        if (active) {
          setFetchedPipelines(res.pipelines ?? []);
        }
      } catch {
        if (active) {
          setFetchedPipelines([]);
        }
      }
    };
    void loadPipelines();
    return () => {
      active = false;
    };
  }, [open, projectId, client, pipelinesProp]);

  const resetForm = () => {
    setBuild(false);
    setTitle("");
    setDescription("");
    setPipelineId(NO_PIPELINE_VALUE);
    setStartImmediately(false);
    setShowInputs(false);
    setInputsText("");
    setError(null);
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (submitting || build || !projectId || !canCreateThread) return;
    const trimmedTitle = title.trim();
    if (!trimmedTitle) {
      setError("Thread title is required.");
      return;
    }

    const parsedInputs = parsePipelineInputsText(inputsText);
    if (parsedInputs.error) {
      setError(parsedInputs.error);
      return;
    }

    const selectedPipeline =
      pipelineId !== NO_PIPELINE_VALUE ? pipelineId : undefined;
    const normalizedParentId = parentId?.trim() || undefined;

    setSubmitting(true);
    setError(null);
    try {
      if (startImmediately && selectedPipeline) {
        const result = await client.post(
          "/api/v1/projects/{project}/threads/create-and-start",
          {
            params: { path: { project: projectId } },
            body: {
              input: {
                title: trimmedTitle,
                ...(description.trim()
                  ? { description: description.trim() }
                  : {}),
                ...(normalizedParentId
                  ? { parent_id: normalizedParentId }
                  : {}),
                pipeline_id: selectedPipeline,
                ...(parsedInputs.inputs ? { inputs: parsedInputs.inputs } : {}),
              },
            },
          },
        );
        resetForm();
        onOpenChange(false);
        onCreated(result.thread_id);
      } else {
        const result = await client.post("/api/v1/projects/{project}/threads", {
          params: { path: { project: projectId } },
          body: {
            input: {
              title: trimmedTitle,
              ...(description.trim()
                ? { description: description.trim() }
                : {}),
              ...(normalizedParentId ? { parent_id: normalizedParentId } : {}),
              ...(selectedPipeline ? { pipeline_id: selectedPipeline } : {}),
              ...(parsedInputs.inputs ? { inputs: parsedInputs.inputs } : {}),
            },
          },
        });
        resetForm();
        onOpenChange(false);
        onCreated(result.thread_id);
      }
    } catch (err) {
      if (err instanceof KodemaApiError) {
        setError(`${err.code}: ${err.message}`);
      } else if (err instanceof Error) {
        setError(err.message);
      } else {
        setError("Failed to create thread");
      }
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Dialog
      open={open}
      onOpenChange={(next) => {
        if (!submitting) onOpenChange(next);
      }}
    >
      <DialogContent className="max-h-[90vh] max-w-lg overflow-auto">
        <DialogHeader>
          <DialogTitle>
            {parentId ? "New Sub-thread" : "New Thread"}
          </DialogTitle>
          <DialogDescription>
            {parentId ? (
              <>
                Create a sub-thread under{" "}
                <span className="font-medium text-foreground">
                  {parentTitle || parentId}
                </span>{" "}
                in project{" "}
                <span className="font-mono text-foreground">{projectId}</span>.
              </>
            ) : (
              <>
                Create a thread room in project{" "}
                <span className="font-mono text-foreground">{projectId}</span>,
                optionally attaching or starting a pipeline.
              </>
            )}
          </DialogDescription>
        </DialogHeader>

        <form onSubmit={(e) => void handleSubmit(e)} className="space-y-3">
          <div className="space-y-1.5">
            <label
              htmlFor="new-task-title"
              className="text-xs font-medium text-foreground"
            >
              Title
            </label>
            <Input
              id="new-task-title"
              value={title}
              onChange={(e) => setTitle(e.target.value)}
              placeholder="e.g. Fix SSE reconnect jitter on mobile Safari"
              autoFocus
              disabled={submitting}
            />
          </div>

          <div className="space-y-1.5">
            <label
              htmlFor="new-task-description"
              className="text-xs font-medium text-foreground"
            >
              Description / Initial Prompt
            </label>
            <Textarea
              id="new-task-description"
              value={description}
              onChange={(e) => setDescription(e.target.value)}
              placeholder="Describe the goal, constraints, or prompt for agents and reviewers…"
              rows={4}
              disabled={submitting}
            />
          </div>

          {canBuild && canCreateThread && (
            <label className="block text-xs">
              <input
                type="checkbox"
                checked={build}
                disabled={submitting}
                onChange={(e) => {
                  setBuild(e.target.checked);
                  setBuildOpened(true);
                }}
              />{" "}
              Build on creation
            </label>
          )}
          {buildOpened && projectId && canBuild && canCreateThread && (
            <div hidden={!build}>
              <BuildPanel
                disabled={!build || submitting}
                onBusyChange={setSubmitting}
                client={client}
                project={projectId}
                pipelines={
                  new Map(pipelines.map((p) => [p.pipeline_id, p.name]))
                }
                target={{
                  create: {
                    project_id: projectId,
                    title: title.trim(),
                    description,
                    ...(parentId && { parent_id: parentId }),
                  },
                }}
                onSuccess={(id) => {
                  resetForm();
                  onOpenChange(false);
                  onCreated(id);
                }}
              />
            </div>
          )}
          {!build && (
            <>
              <div className="space-y-1.5">
                <label className="text-xs font-medium text-foreground">
                  Pipeline (optional)
                </label>
                <Select
                  value={pipelineId}
                  onValueChange={(val) => {
                    const next = val ?? NO_PIPELINE_VALUE;
                    setPipelineId(next);
                    if (next === NO_PIPELINE_VALUE) {
                      setStartImmediately(false);
                    }
                  }}
                >
                  <SelectTrigger>
                    <SelectValue>
                      {pipelineId === NO_PIPELINE_VALUE
                        ? "No pipeline (interactive thread)"
                        : (pipelines.find((p) => p.pipeline_id === pipelineId)
                            ?.name ?? pipelineId)}
                    </SelectValue>
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value={NO_PIPELINE_VALUE}>
                      No pipeline (interactive thread)
                    </SelectItem>
                    {pipelines.map((p) => (
                      <SelectItem key={p.pipeline_id} value={p.pipeline_id}>
                        {p.name} ({p.pipeline_id})
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>

              {pipelineId !== NO_PIPELINE_VALUE && (
                <div className="space-y-2">
                  <label className="flex items-center gap-2 rounded-md border border-border/70 bg-muted/20 px-3 py-2 text-xs text-foreground cursor-pointer">
                    <input
                      type="checkbox"
                      checked={startImmediately}
                      onChange={(e) => setStartImmediately(e.target.checked)}
                      className="accent-primary"
                      disabled={submitting}
                    />
                    <Play className="size-3.5 text-emerald-400" />
                    <span>Start pipeline execution immediately</span>
                  </label>

                  <div className="space-y-1.5">
                    <button
                      type="button"
                      onClick={() => setShowInputs((prev) => !prev)}
                      className="inline-flex items-center gap-1 text-[11px] font-medium text-muted-foreground hover:text-foreground cursor-pointer"
                    >
                      {showInputs ? (
                        <ChevronDown className="size-3.5" />
                      ) : (
                        <ChevronRight className="size-3.5" />
                      )}
                      Pipeline Inputs (optional)
                    </button>
                    {showInputs && (
                      <Textarea
                        value={inputsText}
                        onChange={(e) => setInputsText(e.target.value)}
                        placeholder={
                          'repository=shop/web\nmode=implement\n# or JSON: {"repository":"shop/web"}'
                        }
                        rows={3}
                        className="font-mono text-xs"
                        disabled={submitting}
                      />
                    )}
                  </div>
                </div>
              )}
            </>
          )}
          {!canCreateThread && (
            <div className="rounded-md border border-border/70 bg-muted/30 px-3 py-2 text-xs text-muted-foreground">
              Requires engineer or admin role to create threads.
            </div>
          )}

          {error && (
            <div className="rounded-md border border-destructive/40 bg-destructive/10 px-3 py-2 font-mono text-xs text-destructive-foreground">
              {error}
            </div>
          )}

          <DialogFooter>
            <Button
              type="button"
              size="sm"
              variant="outline"
              onClick={() => onOpenChange(false)}
              disabled={submitting}
            >
              Cancel
            </Button>
            {!build && (
              <Button
                type="submit"
                size="sm"
                disabled={!canCreateThread || submitting || !title.trim()}
                title={
                  !canCreateThread
                    ? "Requires engineer or admin role"
                    : undefined
                }
              >
                {submitting ? (
                  <Loader2 className="size-3.5 animate-spin" />
                ) : startImmediately && pipelineId !== NO_PIPELINE_VALUE ? (
                  <Play className="size-3.5" />
                ) : (
                  <Plus className="size-3.5" />
                )}
                {startImmediately && pipelineId !== NO_PIPELINE_VALUE
                  ? "Create & Start"
                  : "Create Thread"}
              </Button>
            )}
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
