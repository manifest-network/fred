package stream

import (
	"time"

	"github.com/manifest-network/fred/internal/migration"
)

// ConfirmExport and ConfirmImport recheck the original grant used to
// authenticate this exact session, with the local store's verifier.
// A fresh signature for the same transfer cannot extend a stale channel.
// No raw connection, key or permission to run a process is returned.
func ConfirmExport(c ExportSession, a migration.Authority) (migration.Transfer, error) {
	scope, err := a.Export(c.outboundGrant)
	if err != nil || !c.outbound.validFor(a, scope) {
		return migration.Transfer{}, ErrPeer
	}
	return scope, nil
}

func ConfirmImport(c ImportSession, a migration.Authority) (migration.Transfer, error) {
	scope, err := a.Import(c.inboundGrant)
	if err != nil || !c.inbound.validFor(a, scope) {
		return migration.Transfer{}, ErrPeer
	}
	return scope, nil
}

func (s *session) validFor(a migration.Authority, scope migration.Transfer) bool {
	if s == nil || s.lease == nil || s.lease.endpoint.authority != a || s.scope != scope {
		return false
	}
	end, ok := s.lease.ctx.Deadline()
	return ok && time.Now().Before(end) && s.lease.ctx.Err() == nil
}
