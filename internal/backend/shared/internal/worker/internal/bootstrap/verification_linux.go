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
	stage, input, ok := readerArguments(args, env, "verify")
	if !ok {
		return Verification{}, false
	}
	return Verification{stage: stage, description: input}, true
}

// Recheck carries a frozen local journal expectation. It cannot supply a
// delivery description for a paired transfer, even on the same stage.
type Recheck struct {
	stage, record [sha256.Size]byte
}

func (v Recheck) Loan() [sha256.Size]byte   { return v.stage }
func (v Recheck) Record() [sha256.Size]byte { return v.record }

func CurrentRecheck() (Recheck, bool) {
	return parseRecheck(os.Args, os.Environ())
}

func parseRecheck(args, env []string) (Recheck, bool) {
	stage, input, ok := readerArguments(args, env, "recheck")
	if !ok {
		return Recheck{}, false
	}
	return Recheck{stage: stage, record: input}, true
}

func readerArguments(args, env []string, role string) (stage, input [sha256.Size]byte, ok bool) {
	if len(args) != 4 || args[0] != "/proc/self/fd/5" || args[1] != role ||
		len(env) != 1 || env[0] != "GOMAXPROCS=2" {
		return stage, input, false
	}
	stage, input = commitment(args[2]), commitment(args[3])
	return stage, input, stage != [sha256.Size]byte{} && input != [sha256.Size]byte{}
}
