package docker

import (
	"context"

	"github.com/manifest-network/fred/internal/backend/shared"
)

// mustNewCallbackSender builds a sender from a literal test configuration and
// panics on the wiring error the backend's own constructor would return.
func mustNewCallbackSender(cfg shared.CallbackSenderConfig) *shared.CallbackSender {
	sender, err := shared.NewCallbackSender(cfg)
	if err != nil {
		panic(err)
	}
	return sender
}

// mustNewCallbackStorageAttestor is the same for the sender's storage attestor.
func mustNewCallbackStorageAttestor(
	store *shared.CallbackStore,
	verifier shared.CallbackStorageVerifier,
	stopCtx context.Context,
) *shared.CallbackStorageAttestor {
	attestor, err := shared.NewCallbackStorageAttestor(store, verifier, stopCtx)
	if err != nil {
		panic(err)
	}
	return attestor
}
