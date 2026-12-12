package auth

import (
	"bytes"
	"testing"
	"time"
)

func TestPollingResolvedDevicePreservesReissuedUserCode(t *testing.T) {
	store := newAuthStore()
	now := time.Now()
	create := func(seed byte) (string, string) {
		t.Helper()
		var random [40]byte // distinct device codes, identical last eight user-code bytes
		random[0] = seed
		device, code, err := store.createDeviceSession(bytes.NewReader(random[:]), "client", "", time.Minute, now)
		if err != nil {
			t.Fatal(err)
		}
		return device, code
	}
	first, _ := create(1)
	if !store.resolveDeviceSession(secretDigest(first), deviceApproved, UserIdentity{}, now) {
		t.Fatal("failed to approve first device")
	}
	second, code := create(2)
	if _, err := store.pollDeviceSession(first, "client", now); err != nil {
		t.Fatal(err)
	}
	if pending, ok := store.lookupPendingDeviceByUserCode(code, now); !ok || pending.DeviceHash != secretDigest(second) {
		t.Fatal("polling first device lost the second device's user code")
	}
}
