package worker

import "golang.org/x/sys/unix"

// Linux x86-64 struct seccomp_data. Arguments start at byte 16 and
// each occupies two little-endian words. Reject other audit ABIs and
// the x32 syscall bit before interpreting any syscall number.
const (
	numberOffset = 0
	archOffset   = 4
	firstArg     = 16
	secondArg    = 24
	thirdArg     = 32
	x32Bit       = 0x40000000
)

func workerProgram(side treeSide) []unix.SockFilter {
	if side != stoppedTree && side != stagedTree {
		return nil
	}
	const (
		equal   = unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K
		hasBits = unix.BPF_JMP | unix.BPF_JSET | unix.BPF_K
	)
	loadWord := func(offset uint32) unix.SockFilter {
		return unix.SockFilter{Code: unix.BPF_LD | unix.BPF_W | unix.BPF_ABS, K: offset}
	}
	decision := func(result uint32) unix.SockFilter {
		return unix.SockFilter{Code: unix.BPF_RET | unix.BPF_K, K: result}
	}
	kill := decision(unix.SECCOMP_RET_KILL_PROCESS)
	deny := decision(unix.SECCOMP_RET_ERRNO | uint32(unix.EPERM))
	allow := decision(unix.SECCOMP_RET_ALLOW)
	code := []unix.SockFilter{
		loadWord(archOffset),
		{Code: equal, K: unix.AUDIT_ARCH_X86_64, Jt: 1}, kill,
		loadWord(numberOffset),
		{Code: hasBits, K: x32Bit, Jf: 1}, kill,
		// libc may try clone3 first. Its pointer-based flags cannot be
		// inspected here. Fall back to the checked clone ABI.
		{Code: equal, K: unix.SYS_CLONE3, Jf: 1},
		decision(unix.SECCOMP_RET_ERRNO | uint32(unix.ENOSYS)),
	}
	// On a mismatch, skip the entire argument block. Each matching
	// block ends in a return so no argument can become a syscall number.
	const ordinaryClone = 0xff | unix.CLONE_VM | unix.CLONE_FS | unix.CLONE_FILES |
		unix.CLONE_SIGHAND | unix.CLONE_VFORK | unix.CLONE_THREAD | unix.CLONE_SYSVSEM |
		unix.CLONE_SETTLS | unix.CLONE_PARENT_SETTID | unix.CLONE_CHILD_CLEARTID | unix.CLONE_CHILD_SETTID
	branch := func(nr uint32, block []unix.SockFilter) bool {
		if len(block) == 0 || len(block) > 255 || block[len(block)-1].Code != unix.BPF_RET|unix.BPF_K {
			return false
		}
		code = append(code, unix.SockFilter{Code: equal, K: nr, Jf: uint8(len(block))})
		code = append(code, block...)
		return true
	}
	if !branch(unix.SYS_CLONE, []unix.SockFilter{
		loadWord(firstArg + 4),
		{Code: equal, K: 0, Jt: 1}, deny,
		loadWord(firstArg),
		{Code: hasBits, K: ^uint32(ordinaryClone), Jf: 1}, deny, allow,
	}) {
		return nil
	}
	// The final check only reads the privilege lock, the filter
	// mode and individual ambient bits.
	if !branch(unix.SYS_PRCTL, []unix.SockFilter{
		loadWord(firstArg),
		{Code: equal, K: unix.PR_GET_NO_NEW_PRIVS, Jf: 1}, allow,
		{Code: equal, K: unix.PR_GET_SECCOMP, Jf: 1}, allow,
		{Code: equal, K: unix.PR_CAP_AMBIENT, Jt: 1}, deny,
		loadWord(secondArg + 4),
		{Code: equal, K: 0, Jt: 1}, deny,
		loadWord(secondArg),
		{Code: equal, K: unix.PR_CAP_AMBIENT_IS_SET, Jf: 1}, allow, deny,
	}) {
		return nil
	}
	// Permit a lookup only. The full new_limit pointer must be null.
	if !branch(unix.SYS_PRLIMIT64, []unix.SockFilter{
		loadWord(thirdArg),
		{Code: equal, K: 0, Jt: 1}, deny,
		loadWord(thirdArg + 4),
		{Code: equal, K: 0, Jf: 1}, allow, deny,
	}) {
		return nil
	}
	if side == stagedTree {
		// The fixed helper can inspect its standard streams. Each of
		// these three read-only options takes int fd, level and optname.
		if !branch(unix.SYS_GETSOCKOPT, []unix.SockFilter{
			loadWord(firstArg),
			{Code: equal, K: 0, Jt: 2},
			{Code: equal, K: 1, Jt: 1}, deny,
			loadWord(secondArg),
			{Code: equal, K: unix.SOL_SOCKET, Jt: 1}, deny,
			loadWord(thirdArg),
			{Code: equal, K: unix.SO_DOMAIN, Jt: 3},
			{Code: equal, K: unix.SO_TYPE, Jt: 2},
			{Code: equal, K: unix.SO_ACCEPTCONN, Jt: 1}, deny, allow,
		}) {
			return nil
		}
		// The client and its fixed helper may create a connected
		// stream pair. There is no socket, connect, bind or listener.
		if !branch(unix.SYS_SOCKETPAIR, []unix.SockFilter{
			loadWord(firstArg),
			{Code: equal, K: unix.AF_UNIX, Jt: 1}, deny,
			loadWord(secondArg),
			{Code: unix.BPF_ALU | unix.BPF_AND | unix.BPF_K, K: ^uint32(unix.SOCK_CLOEXEC | unix.SOCK_NONBLOCK)},
			{Code: equal, K: unix.SOCK_STREAM, Jt: 1}, deny,
			loadWord(thirdArg),
			{Code: equal, K: 0, Jf: 1}, allow, deny,
		}) {
			return nil
		}
	}
	permit := func(numbers ...uint32) {
		for _, nr := range numbers {
			code = append(code, unix.SockFilter{Code: equal, K: nr, Jf: 1}, allow)
		}
	}
	// Startup of ordinary trusted executables, thread runtime, signals
	// and the process family inside the private PID namespace.
	permit(
		unix.SYS_EXECVE, unix.SYS_EXIT, unix.SYS_EXIT_GROUP, unix.SYS_FORK, unix.SYS_VFORK,
		unix.SYS_WAIT4, unix.SYS_WAITID, unix.SYS_KILL, unix.SYS_TGKILL,
		unix.SYS_ARCH_PRCTL, unix.SYS_SET_TID_ADDRESS, unix.SYS_SET_ROBUST_LIST, unix.SYS_RSEQ,
		unix.SYS_RT_SIGACTION, unix.SYS_RT_SIGPROCMASK, unix.SYS_RT_SIGRETURN,
		unix.SYS_RT_SIGTIMEDWAIT, unix.SYS_RT_SIGSUSPEND, unix.SYS_SIGALTSTACK, unix.SYS_RESTART_SYSCALL,
		unix.SYS_FUTEX, unix.SYS_SCHED_YIELD, unix.SYS_SCHED_GETAFFINITY,
		unix.SYS_GETPID, unix.SYS_GETPPID, unix.SYS_GETTID, unix.SYS_GETPGRP, unix.SYS_GETPGID,
		unix.SYS_GETUID, unix.SYS_GETEUID, unix.SYS_GETGID, unix.SYS_GETEGID,
		unix.SYS_GETRESUID, unix.SYS_GETRESGID, unix.SYS_GETGROUPS, unix.SYS_CAPGET,
		unix.SYS_BRK, unix.SYS_MMAP, unix.SYS_MPROTECT, unix.SYS_MUNMAP, unix.SYS_MREMAP, unix.SYS_MADVISE,
		unix.SYS_GETRANDOM, unix.SYS_GETRLIMIT, unix.SYS_GETRUSAGE,
		unix.SYS_UNAME, unix.SYS_TIME, unix.SYS_TIMES, unix.SYS_GETTIMEOFDAY, unix.SYS_CLOCK_GETTIME,
		unix.SYS_NANOSLEEP, unix.SYS_CLOCK_NANOSLEEP, unix.SYS_ALARM, unix.SYS_SETITIMER,
	)
	// Local descriptors, event loops and read-side filesystem access.
	// The independent private mounts enforce the object boundary.
	// libacl can read or change ACLs relative to an open directory.
	// Preserve the same role split as the older xattr calls.
	permit(
		unix.SYS_READ, unix.SYS_READV, unix.SYS_PREAD64, unix.SYS_WRITE, unix.SYS_WRITEV,
		unix.SYS_CLOSE, unix.SYS_CLOSE_RANGE, unix.SYS_DUP, unix.SYS_DUP2, unix.SYS_DUP3,
		unix.SYS_PIPE, unix.SYS_PIPE2, unix.SYS_FCNTL, unix.SYS_LSEEK, unix.SYS_FADVISE64,
		unix.SYS_POLL, unix.SYS_PPOLL, unix.SYS_SELECT, unix.SYS_PSELECT6,
		unix.SYS_EVENTFD2, unix.SYS_EPOLL_CREATE1, unix.SYS_EPOLL_CTL, unix.SYS_EPOLL_WAIT, unix.SYS_EPOLL_PWAIT,
		unix.SYS_GETCWD, unix.SYS_CHDIR, unix.SYS_FCHDIR, unix.SYS_UMASK, unix.SYS_OPEN, unix.SYS_OPENAT, unix.SYS_OPENAT2,
		unix.SYS_ACCESS, unix.SYS_FACCESSAT, unix.SYS_FACCESSAT2, unix.SYS_READLINK, unix.SYS_READLINKAT,
		unix.SYS_STAT, unix.SYS_LSTAT, unix.SYS_FSTAT, unix.SYS_NEWFSTATAT, unix.SYS_STATX,
		unix.SYS_STATFS, unix.SYS_FSTATFS, unix.SYS_GETDENTS, unix.SYS_GETDENTS64,
		unix.SYS_LISTXATTR, unix.SYS_LLISTXATTR, unix.SYS_FLISTXATTR,
		unix.SYS_GETXATTR, unix.SYS_LGETXATTR, unix.SYS_FGETXATTR, unix.SYS_GETXATTRAT,
	)
	if side == stagedTree {
		permit(
			unix.SYS_PWRITE64, unix.SYS_CREAT, unix.SYS_TRUNCATE, unix.SYS_FTRUNCATE, unix.SYS_FALLOCATE,
			unix.SYS_FSYNC, unix.SYS_FDATASYNC, unix.SYS_MKDIR, unix.SYS_MKDIRAT, unix.SYS_RMDIR,
			unix.SYS_LINK, unix.SYS_LINKAT, unix.SYS_SYMLINK, unix.SYS_SYMLINKAT, unix.SYS_UNLINK, unix.SYS_UNLINKAT,
			unix.SYS_RENAME, unix.SYS_RENAMEAT, unix.SYS_RENAMEAT2,
			unix.SYS_CHMOD, unix.SYS_FCHMOD, unix.SYS_FCHMODAT, unix.SYS_FCHMODAT2,
			unix.SYS_CHOWN, unix.SYS_FCHOWN, unix.SYS_FCHOWNAT, unix.SYS_LCHOWN,
			unix.SYS_UTIME, unix.SYS_UTIMES, unix.SYS_UTIMENSAT,
			unix.SYS_SETXATTR, unix.SYS_LSETXATTR, unix.SYS_FSETXATTR, unix.SYS_SETXATTRAT,
			unix.SYS_REMOVEXATTR, unix.SYS_LREMOVEXATTR, unix.SYS_FREMOVEXATTR, unix.SYS_REMOVEXATTRAT,
		)
	}
	return append(code, deny)
}
