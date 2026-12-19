package postgres

import (
	"context"

	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/control/verify"
)

var _ verify.BindingReader = (*Store)(nil)

func (s *Store) ReadBinding(ctx context.Context, query verify.BindingQuery) (resource.Binding, error) {
	return readers.ReadBinding(ctx, s, query)
}
