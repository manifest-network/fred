package bootstrap

import (
	"crypto/sha256"
	"os"
)

// Verification is a separate, local invocation. The second commitment
// identifies the frozen comparison input, never a runtime image.
type Verification struct {
	stage, description [sha256.Size]byte
}

func (v Verification) Loan() [sha256.Size]byte        { return v.stage }
func (v Verification) Description() [sha256.Size]byte { return v.description }

func CurrentVerification() (Verification, bool) {
	return parseVerification(os.Args, os.Environ())
}

func parseVerification(args, env []string) (Verification, bool) {
	if len(args) != 4 || args[0] != "/proc/self/fd/5" || args[1] != "verify" ||
		len(env) != 1 || env[0] != "GOMAXPROCS=2" {
		return Verification{}, false
	}
	stage, description := commitment(args[2]), commitment(args[3])
	if stage == [sha256.Size]byte{} || description == [sha256.Size]byte{} {
		return Verification{}, false
	}
	return Verification{stage: stage, description: description}, true
}
