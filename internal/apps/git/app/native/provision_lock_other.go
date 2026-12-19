//go:build !unix

package native

import (
	"context"
	"fmt"
	"os"
)

// acquireProvisionFile reports that tenant provisioning needs an advisory
// directory lock this platform does not provide. Provisioning refuses rather
// than publishing without cross-process serialization.
func acquireProvisionFile(ctx context.Context, tenantDirectory string) (*os.File, error) {
	return nil, fmt.Errorf("tenant provisioning needs a Unix advisory lock, which this platform does not provide")
}
