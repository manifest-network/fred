package stream

import (
	"context"
	"math"
	"net"
	"time"

	"golang.org/x/sys/unix"
)

// Both pumps can be blocked on the child at the same time. Observe
// hangup without competing with TLS for even a single byte. A valid peer
// cannot close TCP until after the terminal exchange. TLS CloseWrite
// during that exchange leaves the underlying TCP write side open.
//
// During the pumps, an abort must discard queued output. Otherwise a
// full peer receive window could hide our FIN behind unsent data. Join
// the watcher first. Keep abortive close until the Wait owner accepts
// both pumps and retires its cancellation callback.
func (s *session) monitorPipes(ctx context.Context, cancel context.CancelFunc) (join func(), restore func() error, err error) {
	conn, ok := s.link.NetConn().(*net.TCPConn)
	if !ok {
		return nil, nil, errRelay
	}
	raw, err := conn.SyscallConn()
	if err != nil || conn.SetLinger(0) != nil {
		return nil, nil, errRelay
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(250 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-stop:
				return
			case <-tick.C:
				lost := true
				err := raw.Control(func(fd uintptr) {
					if fd > math.MaxInt32 {
						return
					}
					fds := [1]unix.PollFd{{Fd: int32(fd), Events: unix.POLLRDHUP}}
					_, err := unix.Poll(fds[:], 0)
					lost = (err != nil && err != unix.EINTR) ||
						fds[0].Revents&(unix.POLLERR|unix.POLLHUP|unix.POLLRDHUP|unix.POLLNVAL) != 0
				})
				if err != nil || lost {
					cancel()
					return
				}
			}
		}
	}()
	return func() {
			close(stop)
			<-done
		}, func() error {
			return conn.SetLinger(-1)
		}, nil
}
