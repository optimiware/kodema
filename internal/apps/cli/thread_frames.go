package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
)

func runThreadPost(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"thread", "post"})
	}
	var (
		kindFlag     string
		refFlags     []string
		mentionFlags []string
		metaPairs    []string
		stdinFlag    bool
		projectFlag  string
		idFlag       string
		outputFlag   string
	)
	spec := newArgSpec()
	spec.stringFlag(&kindFlag, "--kind", "-k")
	spec.listFlag(&refFlags, "--ref", "--reference")
	spec.listFlag(&mentionFlags, "--mention")
	spec.listFlag(&metaPairs, "--meta")
	spec.boolFlag(&stdinFlag, "--stdin")
	spec.stringFlag(&projectFlag, "--project", "-p")
	spec.stringFlag(&idFlag, "--id")
	spec.stringFlag(&outputFlag, "--output")
	positionals, _, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) < 1 || len(positionals) > 2 || strings.TrimSpace(positionals[0]) == "" {
		return usage(ports.Err, "thread post requires <thread-id> [<body> | --stdin]")
	}
	threadID := strings.TrimSpace(positionals[0])
	if len(positionals) == 2 && stdinFlag {
		return usage(ports.Err, "specify only one of positional <body> or --stdin")
	}
	format, err := resolveTaskOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}
	kind := strings.TrimSpace(kindFlag)
	if kind == "" {
		kind = api.ThreadKindChat
	}
	var body string
	if stdinFlag {
		if ports.In == nil {
			return failure(ports.Err, fmt.Errorf("stdin is not configured"))
		}
		data, readErr := io.ReadAll(io.LimitReader(ports.In, int64(api.ThreadMaxBodyBytes)+2))
		if readErr != nil {
			return failure(ports.Err, fmt.Errorf("cannot read thread frame body from stdin: %w", readErr))
		}
		body = trimSingleTrailingNewline(string(data))
	} else if len(positionals) == 2 {
		body = positionals[1]
	}
	if strings.TrimSpace(body) == "" && len(refFlags) == 0 {
		return usage(ports.Err, "thread post requires <body>, --stdin, or at least one --ref")
	}
	meta, err := parseKeyValues(metaPairs, "meta")
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if meta["mode"] == "implement" || meta["mode"] == "fix" {
		return usage(ports.Err, "turns are read-only; use thread build <id> <instruction>")
	}
	req := api.ThreadPublishRequest{
		ID:       strings.TrimSpace(idFlag),
		Kind:     kind,
		Mentions: mergeThreadPostMentions(mentionFlags, body),
		Body:     body,
		Refs:     normalizeCLIReferences(refFlags),
		Meta:     meta,
	}
	if err := req.Validate(false); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}
	threadClient, ok := ports.Client.(client.ThreadClient)
	if !ok {
		return failure(ports.Err, fmt.Errorf("configured client does not support thread frames"))
	}
	projectID, err := resolveKVProject(ctx, projectFlag, config, ports, deps)
	if err != nil {
		return failure(ports.Err, err)
	}
	if projectID == "" {
		return usage(ports.Err, "thread post requires --project <id>, KODEMA_PROJECT, or 'kodema use <project>'")
	}
	res, err := threadClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
		ProjectID: projectID,
		ThreadID:  threadID,
		Ephemeral: false,
		Request:   req,
	})
	if err != nil {
		return failure(ports.Err, err)
	}
	if format == OutputJSON {
		if err := json.NewEncoder(ports.Out).Encode(res); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}
	fmt.Fprintf(ports.Out, "thread_id\t%s\nframe_id\t%s\nseq\t%d\nkind\t%s\n", threadID, res.ID, res.Seq, kind)
	if res.DeliveryStatus != "" && res.DeliveryStatus != api.ThreadDeliveryStatusDelivered {
		fmt.Fprintf(ports.Out, "delivery_status\t%s\n", res.DeliveryStatus)
	}
	for _, outcome := range res.Turns {
		turnID := outcome.TurnID
		if turnID == "" {
			turnID = "-"
		}
		if outcome.Reason != "" {
			fmt.Fprintf(ports.Out, "turn\t%s\t%s\t%s\t%s\n", outcome.ServiceID, turnID, outcome.Status, outcome.Reason)
		} else {
			fmt.Fprintf(ports.Out, "turn\t%s\t%s\t%s\n", outcome.ServiceID, turnID, outcome.Status)
		}
	}
	return ExitSuccess
}

func mergeThreadPostMentions(explicit []string, body string) []string {
	merged := make([]string, 0, len(explicit))
	seen := make(map[string]struct{}, len(explicit))
	for _, m := range explicit {
		if m != "" {
			if _, dup := seen[m]; dup {
				continue
			}
			seen[m] = struct{}{}
		}
		merged = append(merged, m)
	}
	for _, extracted := range extractServiceMentions(body) {
		if len(merged) >= api.ThreadMaxMentions {
			break
		}
		if _, dup := seen[extracted]; dup {
			continue
		}
		seen[extracted] = struct{}{}
		merged = append(merged, extracted)
	}
	if len(merged) == 0 {
		return nil
	}
	return merged
}

func runThreadWatch(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"thread", "watch"})
	}
	var (
		projectFlag string
		afterSeqRaw string
		noLiveFlag  bool
		expandRefs  bool
		outputFlag  string
	)
	spec := newArgSpec()
	spec.stringFlag(&projectFlag, "--project", "-p")
	spec.stringFlag(&afterSeqRaw, "--after-seq")
	spec.boolFlag(&noLiveFlag, "--no-live")
	spec.boolFlag(&expandRefs, "--expand-refs")
	spec.stringFlag(&outputFlag, "--output")
	positionals, _, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) != 1 || strings.TrimSpace(positionals[0]) == "" {
		return usage(ports.Err, "thread watch requires <thread-id>")
	}
	threadID := strings.TrimSpace(positionals[0])
	var afterSeq uint64
	if strings.TrimSpace(afterSeqRaw) != "" {
		parsed, parseErr := strconv.ParseUint(strings.TrimSpace(afterSeqRaw), 10, 64)
		if parseErr != nil {
			return usage(ports.Err, fmt.Sprintf("invalid --after-seq %q: must be a non-negative integer", afterSeqRaw))
		}
		afterSeq = parsed
	}
	format, err := resolveTaskOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}
	threadClient, ok := ports.Client.(client.ThreadClient)
	if !ok {
		return failure(ports.Err, fmt.Errorf("configured client does not support thread streaming"))
	}
	projectID, err := resolveKVProject(ctx, projectFlag, config, ports, deps)
	if err != nil {
		return failure(ports.Err, err)
	}
	if projectID == "" {
		return usage(ports.Err, "thread watch requires --project <id>, KODEMA_PROJECT, or 'kodema use <project>'")
	}
	stream, err := threadClient.StreamThread(ctx, client.ThreadStreamRequest{
		ProjectID:   projectID,
		ThreadID:    threadID,
		AfterSeq:    afterSeq,
		IncludeLive: !noLiveFlag,
	})
	if err != nil {
		return failure(ports.Err, err)
	}
	defer func() { _ = stream.Close() }()

	var expander *kvRefExpander
	if expandRefs && format != OutputJSON {
		expander = &kvRefExpander{
			ctx:         ctx,
			ports:       ports,
			projectFlag: projectID,
			config:      config,
			deps:        deps,
			cache:       make(map[string]kvRefFetchResult),
		}
	}
	enc := json.NewEncoder(ports.Out)
	for {
		evt, recvErr := stream.Next(ctx)
		if recvErr != nil {
			if errors.Is(recvErr, io.EOF) || ctx.Err() != nil {
				return ExitSuccess
			}
			return failure(ports.Err, recvErr)
		}
		if format == OutputJSON {
			if err := enc.Encode(evt); err != nil {
				return failure(ports.Err, err)
			}
			if evt.Type == api.ThreadSSEEventSettled || (noLiveFlag && evt.Type == api.ThreadSSEEventCaughtUp) {
				return ExitSuccess
			}
			continue
		}
		switch evt.Type {
		case api.ThreadSSEEventFrame:
			if evt.Frame != nil {
				renderThreadFrame(ports.Out, *evt.Frame, expander)
			}
		case api.ThreadSSEEventCaughtUp:
			if noLiveFlag {
				return ExitSuccess
			}
		case api.ThreadSSEEventLive:
			if evt.Live != nil {
				switch evt.Live.Kind {
				case api.ThreadLiveKindDelta:
					fmt.Fprintf(ports.Out, "[live:%s] %s\n", evt.Live.Author, singleLine(evt.Live.Body, 200))
				case api.ThreadLiveKindPresence:
					status := evt.Live.Meta["status"]
					if status == "" {
						status = evt.Live.Body
					}
					fmt.Fprintf(ports.Out, "[presence] %s %s\n", evt.Live.Author, status)
				}
			}
		case api.ThreadSSEEventSettled:
			if evt.Settled != nil {
				fmt.Fprintf(ports.Out, "[settled] state=%s last_seq=%d", evt.Settled.State, evt.Settled.LastSeq)
				if evt.Settled.ArchiveRef != "" {
					fmt.Fprintf(ports.Out, " archive=%s", evt.Settled.ArchiveRef)
				}
				fmt.Fprintln(ports.Out)
			}
			return ExitSuccess
		}
	}
}

// fetchThreadTimelineSnapshot fetches all currently committed durable frames
// from the live/settled thread room up to caught_up or settled. It degrades
// cleanly (returns nil, false) when the client lacks ThreadClient support,
// project scope cannot be resolved, or the thread endpoint is unavailable.
func fetchThreadTimelineSnapshot(
	ctx context.Context,
	ports Ports,
	projectFlag string,
	config Config,
	deps CommandDeps,
	threadID string,
) ([]api.ThreadFrame, bool) {
	threadClient, ok := ports.Client.(client.ThreadClient)
	if !ok || threadClient == nil {
		return nil, false
	}
	projectID := resolveProject(projectFlag, config, ports, deps)
	if projectID == "" {
		resolved, err := resolveKVProject(ctx, projectFlag, config, ports, deps)
		if err != nil || resolved == "" {
			return nil, false
		}
		projectID = resolved
	}
	snapCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	stream, err := threadClient.StreamThread(snapCtx, client.ThreadStreamRequest{
		ProjectID:   projectID,
		ThreadID:    threadID,
		AfterSeq:    0,
		IncludeLive: false,
	})
	if err != nil {
		return nil, false
	}
	defer func() { _ = stream.Close() }()

	var frames []api.ThreadFrame
	for {
		evt, recvErr := stream.Next(snapCtx)
		if recvErr != nil {
			if errors.Is(recvErr, io.EOF) {
				return frames, len(frames) > 0
			}
			return frames, len(frames) > 0
		}
		switch evt.Type {
		case api.ThreadSSEEventFrame:
			if evt.Frame != nil {
				frames = append(frames, *evt.Frame)
			}
		case api.ThreadSSEEventCaughtUp, api.ThreadSSEEventSettled:
			return frames, len(frames) > 0
		}
	}
}

func renderThreadFrames(out io.Writer, frames []api.ThreadFrame, expander *kvRefExpander) {
	fmt.Fprintln(out, "\ntimeline:")
	for _, frame := range frames {
		renderThreadFrame(out, frame, expander)
	}
}

func renderThreadFrame(out io.Writer, frame api.ThreadFrame, expander *kvRefExpander) {
	ts := "-"
	if !frame.TS.IsZero() {
		ts = frame.TS.UTC().Format(time.RFC3339)
	}
	author := frame.Author
	if author == "" {
		author = "unknown"
	}
	kind := frame.Kind
	if kind == "" {
		kind = api.ThreadKindChat
	}
	normalizedBody := strings.ReplaceAll(frame.Body, "\r\n", "\n")
	bodyLines := strings.Split(strings.TrimRight(normalizedBody, "\n"), "\n")
	if len(bodyLines) == 0 {
		bodyLines = []string{""}
	}
	fmt.Fprintf(out, "[%s] [%s] %s: %s\n", ts, kind, author, bodyLines[0])
	for _, line := range bodyLines[1:] {
		fmt.Fprintf(out, "  %s\n", line)
	}
	if len(frame.Refs) > 0 {
		fmt.Fprintln(out, "  refs:")
		for _, ref := range frame.Refs {
			fmt.Fprintf(out, "    %s\n", ref)
			if expander == nil {
				continue
			}
			key, isKVURI, valid := parseKVReference(ref)
			if !valid {
				if isKVURI {
					fmt.Fprintln(out, "      [unavailable: invalid KV reference]")
				}
				continue
			}
			obj, err := expander.fetch(key)
			if err != nil {
				fmt.Fprintf(out, "      [unavailable: %s]\n", publicMessage(err))
				continue
			}
			renderExpandedKVObject(out, obj)
		}
	}
}

func renderExplorePin(out io.Writer, t api.TurnView) {
	if p := t.PinnedContext; p != nil && p.CodingRevision != nil {
		fmt.Fprintf(out, "Explore\t%s checkout_commit=%s revision=%d\n", t.TurnID, p.CheckoutCommit, p.WorkRevision)
	}
}

// Read-only turn pins come from the submitted Turn, never the current thread.
func renderExploreTurns(ctx context.Context, ports Ports, out io.Writer, threadID string) {
	turns, err := client.TurnList(ctx, ports.Client, api.TurnListRequest{ThreadID: threadID, Limit: 10})
	if err != nil {
		return
	}
	for _, turn := range turns.Turns {
		renderExplorePin(out, turn)
	}
}
