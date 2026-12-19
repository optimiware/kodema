package event

import (
	"encoding/json"
	"time"

	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

type CommandIDs interface {
	NewReceiptID() (id.ReceiptID, error)
	NewEventID() (id.EventID, error)
}

// CommandRecords gives a receipt and its audit row the same owner and time.
// A nil result leaves the response to the commit port. Callers attach any
// execution, snapshot hash or operation-specific audit detail before commit.
func CommandRecords(ids CommandIDs, scope tenancy.Scope, actor id.PrincipalID, operation, callerKey string,
	content receipt.Content, at time.Time, result any) (receipt.Record, Audit, error) {
	hash, err := receipt.Fingerprint(content)
	if err != nil {
		return receipt.Record{}, Audit{}, err
	}
	return HashedCommandRecords(ids, scope, actor, operation, callerKey, hash, at, result)
}

// HashedCommandRecords accepts a fingerprint already computed by Control,
// before sealing a secret or freezing a push selection.
func HashedCommandRecords(ids CommandIDs, scope tenancy.Scope, actor id.PrincipalID, operation, callerKey, hash string,
	at time.Time, result any) (receipt.Record, Audit, error) {
	key := receipt.Key{TenantID: scope.TenantID, ProjectID: scope.ProjectID, PrincipalID: actor, Operation: operation, CallerKey: callerKey}
	if err := key.Validate(); err != nil {
		return receipt.Record{}, Audit{}, err
	}
	rid, err := ids.NewReceiptID()
	if err != nil {
		return receipt.Record{}, Audit{}, err
	}
	record := receipt.Record{ID: rid, Key: key, ContentHash: hash, At: at}
	if result != nil {
		record.Result, err = json.Marshal(result)
		if err != nil {
			return receipt.Record{}, Audit{}, fault.Wrap(fault.InternalFailure, "receipt result could not be encoded", err)
		}
	}
	aid, err := ids.NewEventID()
	if err != nil {
		return receipt.Record{}, Audit{}, err
	}
	return record, Audit{ID: aid, Scope: scope, Actor: actor, Operation: operation, At: at}, nil
}

// ShellEvent records publication intent. Its actor can differ from the
// receipt owner, notably when an assigned reply resumes the initiator's run.
func ShellEvent(ids CommandIDs, kind Type, scope tenancy.Scope, subject string, version uint64, actor id.PrincipalID, at time.Time) (Envelope, error) {
	key, err := ids.NewEventID()
	if err != nil {
		return Envelope{}, err
	}
	return NewEnvelope(key, Source{Kind: SourceShell, PrincipalID: actor}, scope, at,
		EnvelopeInput{Type: kind, SubjectID: subject, SubjectVersion: version})
}

func PublishEffect() PostCommitEffect {
	return PostCommitEffect{Kind: PostPublishEvent}
}
