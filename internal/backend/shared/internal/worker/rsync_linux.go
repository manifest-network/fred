package worker

import "golang.org/x/sys/unix"

// Build fresh arguments for the one role accepted with the pinned root.
// Neither side accepts a path, option, remote command or environment
// from the caller. Apply protocol exclusions on both sides. hidePrivate masks the
// private roots even if a peer ignores these exclusions.
func (side treeSide) rsyncArguments() []string {
	switch side {
	case stoppedTree:
		return []string{"/rsync", "--server", "--sender", "-lHogtpAXrxSe.iLsfxCIvu",
			"--numeric-ids", "--protocol=31",
			"--filter=+x user.*", "--filter=-x *",
			"--exclude=/.fred-project-id", "--exclude=/_wp", ".", "/volume/"}
	case stagedTree:
		// The receiver has ambient capabilities and a nonzero uid.
		// --super makes it attempt numeric ownership restoration. No
		// --devices, --specials, --inplace or partial-data fallback.
		// Require a flush on the writing descriptor. The independent
		// reader cannot reproduce every writeback error after reopen.
		return []string{"/rsync", "--protocol=31", "--blocking-io", "--quiet",
			"--recursive", "--links", "--perms", "--times", "--owner", "--group",
			"--super", "--numeric-ids", "--modify-window=-1", "--acls", "--xattrs",
			"--filter=+x user.*", "--filter=-x *",
			"--hard-links", "--sparse", "--one-file-system", "--fsync",
			"--exclude=/.fred-project-id", "--exclude=/_wp",
			"--rsh=/bridge", "--", "source:/volume/", "/volume/"}
	default:
		return nil
	}
}

// Replace the disposable loader without a fork, on its original locked
// thread. The launcher must terminate the process on ANY return. A failed
// exec leaves this view spent and cannot fall back to another executable.
func (v filteredView) execRsync() error {
	if !v.filteredOnThread() {
		return errIsolation
	}
	l := v.filteredStreams.sealedThread
	if !l.execSpent.CompareAndSwap(false, true) {
		return errIsolation
	}
	args := l.receivedRoot.loaderCommitment.loanRole.rsyncArguments()
	if len(args) == 0 {
		return errIsolation
	}
	_ = unix.Exec("/rsync", args, []string{"LC_ALL=C", "GOMAXPROCS=2"})
	return errIsolation
}
