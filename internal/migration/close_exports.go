package migration

import "net/http"

const CloseExportsPath = "/migrations/source/close-exports"

// CloseExports names the exact last epoch on A. Unlike retiring a single
// grant, this command forbids even a later epoch for that protected set.
// It cannot revoke a live worker or choose a placement decision.
type CloseExports struct{ closeExports authenticatedTransfer }

func (v Verifier) VerifyCloseExports(r *http.Request, body []byte) (CloseExports, error) {
	c, err := v.verifyTransfer(r, body)
	if err != nil {
		return CloseExports{}, err
	}
	if err := c.scope.Source.Intent.Source.checkPath(r, CloseExportsPath); err != nil {
		return CloseExports{}, err
	}
	return CloseExports{closeExports: c}, nil
}

func (a Authority) CloseExports(c CloseExports) (Transfer, error) {
	return a.acceptTransfer(c.closeExports)
}
