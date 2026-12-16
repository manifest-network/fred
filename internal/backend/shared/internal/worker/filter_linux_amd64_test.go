package worker

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// Interpret the emitted instructions against a synthetic seccomp_data.
// This checks jump targets and common fallthroughs independently from
// the builder. No host thread installs a filter or invokes the probes.
func evaluateWorkerFilter(t *testing.T, program []unix.SockFilter, arch, nr uint32, args ...uint64) uint32 {
	t.Helper()
	var input [64]byte
	binary.LittleEndian.PutUint32(input[0:], nr)
	binary.LittleEndian.PutUint32(input[4:], arch)
	for i, arg := range args {
		binary.LittleEndian.PutUint64(input[16+8*i:], arg)
	}
	var a uint32
	for pc := 0; pc < len(program); pc++ {
		i := program[pc]
		switch i.Code {
		case unix.BPF_LD | unix.BPF_W | unix.BPF_ABS:
			a = binary.LittleEndian.Uint32(input[i.K:])
		case unix.BPF_ALU | unix.BPF_AND | unix.BPF_K:
			a &= i.K
		case unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K, unix.BPF_JMP | unix.BPF_JSET | unix.BPF_K:
			match := a == i.K
			if i.Code&unix.BPF_JSET == unix.BPF_JSET {
				match = a&i.K != 0
			}
			if match {
				pc += int(i.Jt)
			} else {
				pc += int(i.Jf)
			}
		case unix.BPF_RET | unix.BPF_K:
			return i.K
		default:
			t.Fatalf("unexpected instruction %x at %d", i.Code, pc)
		}
	}
	t.Fatal("filter fell through")
	return 0
}

func TestWorkerFilterUsesExactABIAndRole(t *testing.T) {
	require.Empty(t, workerProgram(0))
	for _, side := range []treeSide{stoppedTree, stagedTree} {
		program := workerProgram(side)
		require.NotEmpty(t, program)
		const allow = uint32(unix.SECCOMP_RET_ALLOW)
		const deny = unix.SECCOMP_RET_ERRNO | uint32(unix.EPERM)
		check := func(want, nr uint32, args ...uint64) {
			t.Helper()
			require.Equal(t, want, evaluateWorkerFilter(t, program, unix.AUDIT_ARCH_X86_64, nr, args...), "syscall %d args %x", nr, args)
		}
		for _, nr := range []uint32{unix.SYS_EXECVE, unix.SYS_OPENAT, unix.SYS_FSTATFS, unix.SYS_GETXATTR, unix.SYS_GETXATTRAT, unix.SYS_READ, unix.SYS_WRITE, unix.SYS_EXIT_GROUP} {
			check(allow, nr)
			for _, arch := range []uint32{0, unix.AUDIT_ARCH_I386, unix.AUDIT_ARCH_AARCH64} {
				require.EqualValues(t, unix.SECCOMP_RET_KILL_PROCESS, evaluateWorkerFilter(t, program, arch, nr))
			}
			check(unix.SECCOMP_RET_KILL_PROCESS, nr|0x40000000)
		}
		for _, nr := range []uint32{
			unix.SYS_MOUNT, unix.SYS_UMOUNT2, unix.SYS_MOVE_MOUNT, unix.SYS_PIVOT_ROOT, unix.SYS_MOUNT_SETATTR,
			unix.SYS_OPEN_TREE, unix.SYS_UNSHARE, unix.SYS_SETNS, unix.SYS_CHROOT, unix.SYS_PTRACE, unix.SYS_BPF,
			unix.SYS_SECCOMP, unix.SYS_IOCTL, unix.SYS_IO_URING_SETUP, unix.SYS_SETUID, unix.SYS_SETGID,
			unix.SYS_SETFSUID, unix.SYS_SETFSGID, unix.SYS_SETRLIMIT,
			unix.SYS_MEMFD_CREATE, unix.SYS_CAPSET, unix.SYS_SOCKET, unix.SYS_CONNECT, unix.SYS_BIND, unix.SYS_ACCEPT,
			unix.SYS_LISTEN, unix.SYS_SENDMSG, unix.SYS_RECVMSG, unix.SYS_OPEN_BY_HANDLE_AT, unix.SYS_KEYCTL,
			unix.SYS_MKNOD, unix.SYS_MKNODAT, unix.SYS_PIDFD_GETFD, unix.SYS_PROCESS_VM_READV, unix.SYS_EXECVEAT, 1023,
		} {
			check(deny, nr)
		}
		check(unix.SECCOMP_RET_ERRNO|uint32(unix.ENOSYS), unix.SYS_CLONE3)
		check(allow, unix.SYS_CLONE, uint64(unix.SIGCHLD))
		check(allow, unix.SYS_CLONE, unix.CLONE_VM|unix.CLONE_FS|unix.CLONE_FILES|unix.CLONE_SIGHAND|unix.CLONE_THREAD|unix.CLONE_SETTLS)
		for _, flag := range []uint64{unix.CLONE_NEWIPC, unix.CLONE_NEWNS, unix.CLONE_NEWUSER, unix.CLONE_NEWNET, unix.CLONE_NEWPID, unix.CLONE_NEWCGROUP, unix.CLONE_NEWUTS, unix.CLONE_PARENT, 1 << 32, 1 << 63} {
			check(deny, unix.SYS_CLONE, flag|uint64(unix.SIGCHLD))
		}
		check(allow, unix.SYS_PRCTL, unix.PR_GET_NO_NEW_PRIVS)
		check(allow, unix.SYS_PRCTL, unix.PR_GET_SECCOMP)
		check(allow, unix.SYS_PRCTL, unix.PR_CAP_AMBIENT, unix.PR_CAP_AMBIENT_IS_SET)
		check(deny, unix.SYS_PRCTL, unix.PR_SET_NO_NEW_PRIVS)
		check(deny, unix.SYS_PRCTL, unix.PR_CAP_AMBIENT, unix.PR_CAP_AMBIENT_RAISE)
		check(deny, unix.SYS_PRCTL, unix.PR_CAP_AMBIENT, unix.PR_CAP_AMBIENT_LOWER)
		check(deny, unix.SYS_PRCTL, unix.PR_CAP_AMBIENT, unix.PR_CAP_AMBIENT_CLEAR_ALL)
		check(deny, unix.SYS_PRCTL, unix.PR_CAP_AMBIENT, 1<<32|unix.PR_CAP_AMBIENT_IS_SET)
		check(deny, unix.SYS_PRCTL, unix.PR_SET_SECCOMP)
		check(allow, unix.SYS_PRLIMIT64, 0, unix.RLIMIT_NOFILE, 0, 1)
		for _, ptr := range []uint64{1, 1 << 32, 1 << 63, 1<<32 | 1} {
			check(deny, unix.SYS_PRLIMIT64, 0, unix.RLIMIT_NOFILE, ptr, 0)
		}
		check(deny, unix.SYS_SOCKETPAIR, unix.AF_INET, unix.SOCK_STREAM)
		check(deny, unix.SYS_SOCKETPAIR, unix.AF_UNIX, unix.SOCK_DGRAM)
		check(deny, unix.SYS_SOCKETPAIR, unix.AF_UNIX, unix.SOCK_STREAM, 1)
		roleResult := deny
		if side == stagedTree {
			roleResult = allow
		}
		for _, option := range []uint64{unix.SO_DOMAIN, unix.SO_TYPE, unix.SO_ACCEPTCONN} {
			for _, fd := range []uint64{0, 1} {
				check(roleResult, unix.SYS_GETSOCKOPT, fd, unix.SOL_SOCKET, option)
				check(deny, unix.SYS_GETSOCKOPT, fd, unix.SOL_IP, option)
				check(deny, unix.SYS_SETSOCKOPT, fd, unix.SOL_SOCKET, option)
			}
			for _, fd := range []uint64{2, 3, 4, 1<<32 - 1} {
				check(deny, unix.SYS_GETSOCKOPT, fd, unix.SOL_SOCKET, option)
			}
		}
		check(deny, unix.SYS_GETSOCKOPT, 0, unix.SOL_SOCKET, unix.SO_ERROR)
		check(deny, unix.SYS_GETSOCKOPT, 1, unix.SOL_SOCKET, unix.SO_PEERCRED)
		check(roleResult, unix.SYS_SOCKETPAIR, unix.AF_UNIX, unix.SOCK_STREAM)
		check(roleResult, unix.SYS_SOCKETPAIR, unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC|unix.SOCK_NONBLOCK)
		for _, nr := range []uint32{unix.SYS_MKDIRAT, unix.SYS_FCHOWNAT, unix.SYS_FCHMODAT, unix.SYS_RENAMEAT2, unix.SYS_SETXATTR, unix.SYS_SETXATTRAT,
			unix.SYS_REMOVEXATTRAT, unix.SYS_UNLINKAT} {
			check(roleResult, nr)
		}
	}
}

func TestWorkerFilterRequiresSealedView(t *testing.T) {
	for _, v := range []sealedView{{}, {sealedThread: &isolatedThread{loaderTID: -1}}} {
		ready, err := v.restrictSyscalls()
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, ready)
		require.False(t, ready.filteredOnThread())
	}
}
