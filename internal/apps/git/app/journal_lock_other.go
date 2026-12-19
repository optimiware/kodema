//go:build !unix

package app

import "fmt"

func lockJournal(_ string, offline bool) (func(), error) {
	if offline {
		return nil, fmt.Errorf("offline reconciliation requires filesystem locking")
	}
	return func() {}, nil
}
