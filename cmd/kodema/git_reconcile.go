package main

import (
	"context"
	"flag"
	"fmt"
	"io"

	gitapp "github.com/optimiware/kodema/internal/apps/git/app"
	"github.com/optimiware/kodema/internal/id"
)

func runGitReconcileManaged(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	var q gitapp.ReconcileManagedConfig
	flags := flag.NewFlagSet("git reconcile-managed-receive", flag.ContinueOnError)
	flags.SetOutput(stderr)
	tenant := flags.String("tenant", "", "tenant identity")
	flags.StringVar(&q.StorageRoot, "storage-root", "", "absolute Git storage root")
	flags.StringVar(&q.JournalDirectory, "journal-dir", "", "absolute receive journal directory")
	flags.StringVar(&q.Repository, "repository", "", "tenant-relative repository")
	flags.StringVar(&q.Ref, "ref", "", "full managed work ref")
	flags.StringVar(&q.SourceEventID, "source-event-id", "", "journal source event identity")
	flags.StringVar(&q.VerificationID, "verification-id", "", "effect verification identity")
	flags.StringVar(&q.ObservedCommit, "observed-commit", "", "full live candidate OID")
	flags.BoolVar(&q.ConfirmedStopped, "confirmed-stopped", false, "confirm exclusive offline maintenance after stopping the worker and all native children; close without proof")
	if err := flags.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 || !q.ConfirmedStopped {
		flags.Usage()
		return 2
	}
	q.TenantID = id.TenantID(*tenant)
	if err := gitapp.ReconcileManagedReceive(ctx, q); err != nil {
		fmt.Fprintf(stderr, "kodema: %v\n", err)
		return 1
	}
	fmt.Fprintln(stdout, "managed receive closed without proof")
	return 0
}
