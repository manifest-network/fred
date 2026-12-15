package migration

import "net/http"

const (
	DrainExportPath = "/migrations/source/drain-export"
	DrainImportPath = "/migrations/destination/drain-import"
)

// A signed drain requests reconciliation of one admitted attempt.
// It supplies no proof of worker absence, cleanup, or successful import.
type DrainExport struct{ drainExport authenticatedTransfer }
type DrainImport struct{ drainImport authenticatedTransfer }

func (v Verifier) VerifyDrainExport(r *http.Request, body []byte) (DrainExport, error) {
	c, err := v.verifyTransfer(r, body)
	if err != nil {
		return DrainExport{}, err
	}
	if err := c.scope.Source.Intent.Source.checkPath(r, DrainExportPath); err != nil {
		return DrainExport{}, err
	}
	return DrainExport{drainExport: c}, nil
}

func (v Verifier) VerifyDrainImport(r *http.Request, body []byte) (DrainImport, error) {
	c, err := v.verifyTransfer(r, body)
	if err != nil {
		return DrainImport{}, err
	}
	if err := c.scope.Source.Intent.Destination.checkPath(r, DrainImportPath); err != nil {
		return DrainImport{}, err
	}
	return DrainImport{drainImport: c}, nil
}

func (a Authority) DrainExport(c DrainExport) (Transfer, error) {
	return a.acceptTransfer(c.drainExport)
}

func (a Authority) DrainImport(c DrainImport) (Transfer, error) {
	return a.acceptTransfer(c.drainImport)
}
