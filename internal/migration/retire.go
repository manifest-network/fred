package migration

import "net/http"

const (
	RetireExportPath = "/migrations/source/retire-export"
	RetireImportPath = "/migrations/destination/retire-import"
)

// Retiring a transfer prevents a delayed launch, including when the
// original grant never arrived. It must name the exact transfer and role.
// The command supplies no evidence that an admitted process has exited.
type RetireExport struct{ retireExport authenticatedTransfer }
type RetireImport struct{ retireImport authenticatedTransfer }

func (v Verifier) VerifyRetireExport(r *http.Request, body []byte) (RetireExport, error) {
	c, err := v.verifyTransfer(r, body)
	if err != nil {
		return RetireExport{}, err
	}
	if err := c.scope.Source.Intent.Source.checkPath(r, RetireExportPath); err != nil {
		return RetireExport{}, err
	}
	return RetireExport{retireExport: c}, nil
}

func (v Verifier) VerifyRetireImport(r *http.Request, body []byte) (RetireImport, error) {
	c, err := v.verifyTransfer(r, body)
	if err != nil {
		return RetireImport{}, err
	}
	if err := c.scope.Source.Intent.Destination.checkPath(r, RetireImportPath); err != nil {
		return RetireImport{}, err
	}
	return RetireImport{retireImport: c}, nil
}

func (a Authority) RetireExport(c RetireExport) (Transfer, error) {
	return a.acceptTransfer(c.retireExport)
}

func (a Authority) RetireImport(c RetireImport) (Transfer, error) {
	return a.acceptTransfer(c.retireImport)
}
