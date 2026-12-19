package readers

import (
	"context"
	"iter"

	"github.com/optimiware/kodema/internal/control/coding/selection"
	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/verify"
	"github.com/optimiware/kodema/internal/fault"
)

// BindingReader reads current verification evidence, never durable permission.
type BindingReader struct {
	scanner store.Scanner
}

// NewBindingReader builds the binding reader.
func NewBindingReader(scanner store.Scanner) (*BindingReader, error) {
	if scanner == nil {
		return nil, fault.New(fault.InvalidInput, "binding reader requires a scanner")
	}
	return &BindingReader{scanner: scanner}, nil
}

var _ verify.BindingReader = (*BindingReader)(nil)

// ReadBinding returns the current binding that authorizes one calling service
// on one resource.
func (reader *BindingReader) ReadBinding(ctx context.Context, query verify.BindingQuery) (resource.Binding, error) {
	return ReadBinding(ctx, reader.scanner, query)
}

// ReadBinding uses the unique project, resource and enforcing service tuple.
func ReadBinding(ctx context.Context, scanner store.Scanner, query verify.BindingQuery) (resource.Binding, error) {
	if err := ctx.Err(); err != nil {
		return resource.Binding{}, err
	}
	if err := query.Validate(); err != nil {
		return resource.Binding{}, err
	}
	if query.Scope.TenantScoped() {
		return resource.Binding{}, fault.New(fault.InvalidInput, "a binding read requires a project scope")
	}
	page, err := scanner.Query(ctx, query.Scope, store.ScanQuery{
		Table: "resource_bindings",
		Equals: map[string]any{
			"resource_id": string(query.ResourceID),
			"service_id":  string(query.ServiceID),
		},
		Limit: 1,
	})
	if err != nil {
		return resource.Binding{}, err
	}
	if len(page.Rows) == 0 {
		return resource.Binding{}, fault.New(fault.NotFound, "no binding for the requested resource and service")
	}
	binding, err := page.Rows[0].DecodeBinding()
	if err != nil {
		return resource.Binding{}, err
	}
	if binding.Scope != query.Scope || binding.ResourceID != query.ResourceID || binding.EnforcingService != query.ServiceID {
		return resource.Binding{}, fault.New(fault.InternalFailure, "stored binding does not match its lookup identity")
	}
	if err := binding.Validate(); err != nil {
		return resource.Binding{}, fault.Wrap(fault.InternalFailure, "durable binding row is not usable evidence", err)
	}
	return binding, nil
}

// Bindings preserves row order and the raw evidence needed for a selection
// guard. Exact lookups can stop early; ambiguity checks consume every page.
func Bindings(ctx context.Context, scanner store.Scanner, scope tenancy.Scope, resourceID string) iter.Seq2[selection.Binding, error] {
	return func(yield func(selection.Binding, error) bool) {
		query := store.ScanQuery{Table: "resource_bindings", OrderBy: []store.Order{{Column: "id"}}, Limit: store.MaxQueryLimit}
		if resourceID != "" {
			query.Equals = map[string]any{"resource_id": resourceID}
		}
		for {
			page, err := scanner.Query(ctx, scope, query)
			if err != nil {
				yield(selection.Binding{}, err)
				return
			}
			for _, row := range page.Rows {
				b, err := row.DecodeBinding()
				if err != nil {
					yield(selection.Binding{}, err)
					return
				}
				if b.Scope != scope || resourceID != "" && string(b.ResourceID) != resourceID {
					continue
				}
				if !yield(selection.Binding{Binding: b, Row: row}, nil) {
					return
				}
			}
			if !page.HasMore {
				return
			}
			if page.Next == "" || page.Next == query.After {
				yield(selection.Binding{}, fault.New(fault.InternalFailure, "missing binding page cursor"))
				return
			}
			query.After = page.Next
		}
	}
}
