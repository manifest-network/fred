package stream

import (
	"context"
	"math"
	"net"
	"os"
	"os/exec"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/util"
)

// The launcher owns Start. This adapter owns both pipe pairs and Wait.
// In particular, never use StdoutPipe with a concurrent cmd.Wait, which
// could close the output reader while it still contains the last bytes.
type processPipes struct {
	pipeSession             *session
	pipeRole                relayDirection
	pipeCommand             *exec.Cmd
	childInput, childOutput *os.File
	feedChild, drainChild   *os.File
}

func (p SenderLink) senderPipes(c ExportSession, a migration.Authority, cmd *exec.Cmd) (*processPipes, error) {
	if !p.Matches(c) {
		return nil, errRelay
	}
	if _, err := ConfirmExport(c, a); err != nil {
		return nil, errRelay
	}
	return p.readySender.preparePipes(senderData, cmd)
}

func (p ReceiverLink) receiverPipes(c ImportSession, a migration.Authority, cmd *exec.Cmd) (*processPipes, error) {
	if !p.Matches(c) {
		return nil, errRelay
	}
	if _, err := ConfirmImport(c, a); err != nil {
		return nil, errRelay
	}
	return p.readyReceiver.preparePipes(receiverData, cmd)
}

func (s *session) preparePipes(role relayDirection, cmd *exec.Cmd) (*processPipes, error) {
	s.processMu.Lock()
	defer s.processMu.Unlock()
	if s.pipesPrepared != nil || s.runBound.Load() || !role.valid() ||
		cmd == nil || cmd.Stdin != nil || cmd.Stdout != nil || cmd.Stderr != nil || cmd.Process != nil || cmd.ProcessState != nil {
		return nil, errRelay
	}
	in, feed, err := os.Pipe()
	if err != nil {
		_ = s.close()
		return nil, errRelay
	}
	drain, out, err := os.Pipe()
	if err != nil {
		_ = in.Close()
		_ = feed.Close()
		_ = s.close()
		return nil, errRelay
	}
	cmd.Stdin, cmd.Stdout = in, out
	s.pipesPrepared = &processPipes{
		pipeSession: s, pipeRole: role, pipeCommand: cmd,
		childInput: in, childOutput: out, feedChild: feed, drainChild: drain,
	}
	return s.pipesPrepared, nil
}

// The session owns the spend. Even a value copy of a pipe set is
// not the original owner. Leave a stale caller without teardown power.
func (p *processPipes) takePipes() bool {
	if p == nil || p.pipeSession == nil {
		return false
	}
	s := p.pipeSession
	s.processMu.Lock()
	defer s.processMu.Unlock()
	if s.pipesPrepared != p || s.pipesTaken {
		return false
	}
	s.pipesTaken = true
	return true
}

// The parent must drop its copies of the child's ends even on a failed
// launch. Otherwise the child can never observe peer EOF, or the parent
// can wait forever on an output pipe with one writer left open.
func (p *processPipes) dropChildEnds() bool {
	first := p.childInput.Close()
	second := p.childOutput.Close()
	return first == nil && second == nil
}

func (p *processPipes) closeLocalEnds() {
	_ = p.feedChild.Close()
	_ = p.drainChild.Close()
}

// Kill is best effort and only addresses the exact leader. Neither
// a kill nor a return from Wait certifies that descendants are gone.
// The worker-domain owner still owes independent drain and cleanup.
func (p *processPipes) interruptPumps() {
	_ = p.pipeSession.close()
	p.closeLocalEnds()
	if child := p.pipeCommand.Process; child != nil {
		_ = child.Kill()
	}
}

func (p *processPipes) abortLaunch() {
	p.interruptPumps()
	if p.pipeCommand.Process != nil && p.pipeCommand.ProcessState == nil {
		_ = p.pipeCommand.Wait()
	}
}

// The launcher defers this immediately after preparation. On any error
// before the pumps take ownership, including a post-Start refusal, this
// owner closes the pipes and reaps the child. It never races a second Wait.
func (p *processPipes) discardPipes() {
	if p.takePipes() {
		p.dropChildEnds()
		p.abortLaunch()
	}
}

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

// A foreign or copied caller cannot interrupt an operation it does not
// own. After taking the pipes, even a pre-canceled call owes teardown.
func (p *processPipes) supervise(ctx context.Context, s *session, cmd *exec.Cmd, role relayDirection) (relayExit, error) {
	var none relayExit
	if p == nil || s == nil || p.pipeSession != s || p.pipeCommand != cmd || p.pipeRole != role ||
		!p.takePipes() {
		return none, errRelay
	}
	if !p.dropChildEnds() || util.IsNilInterface(ctx) || ctx.Err() != nil || !s.runLive() ||
		!startedProcess(cmd) || cmd.Stdin != p.childInput || cmd.Stdout != p.childOutput || cmd.Stderr != nil {
		p.abortLaunch()
		return none, errRelay
	}
	defer p.closeLocalEnds()
	work, cancel := context.WithCancel(ctx)
	defer cancel()
	detach := context.AfterFunc(s.lease.ctx, cancel)
	defer detach()
	join, restore, err := s.monitorPipes(work, cancel)
	if err != nil {
		p.abortLaunch()
		return none, errRelay
	}
	stopped := make(chan struct{})
	stopAbort := context.AfterFunc(work, func() {
		p.interruptPumps()
		close(stopped)
	})
	reverse := senderData
	if role == senderData {
		reverse = receiverData
	}
	l := s.lease.endpoint.limits
	var output sentEnd
	var input deliveredEnd
	var pumps sync.WaitGroup
	pumps.Go(func() {
		var err error
		output, err = l.sendFrames(work, role, p.drainChild, s.link)
		if err != nil {
			cancel()
		}
	})
	pumps.Go(func() {
		var err error
		input, err = l.receiveFrames(work, reverse, s.link, p.feedChild)
		if err != nil {
			cancel()
		}
	})
	waitErr := cmd.Wait()
	if waitErr != nil {
		cancel()
	}
	pumps.Wait()
	join()
	if !stopAbort() {
		<-stopped
		return none, errRelay
	}
	if waitErr != nil || work.Err() != nil || !s.runLive() || restore() != nil {
		_ = s.close()
		return none, errRelay
	}
	return relayExit{exitChannel: s, exitSent: output, exitDelivered: input, exitStatus: cmd.ProcessState}, nil
}

func (r senderRun) finishSender(ctx context.Context, pipes *processPipes, description []byte) error {
	exit, err := pipes.supervise(ctx, r.senderSession, r.senderCommand, senderData)
	if err != nil {
		return errRelay
	}
	if err := r.sendNotice(ctx, exit, description); err != nil {
		_ = r.senderSession.close()
		return errRelay
	}
	return nil
}

func (r receiverRun) finishReceiver(ctx context.Context, pipes *processPipes) (terminalNotice, error) {
	exit, err := pipes.supervise(ctx, r.receiverSession, r.receiverCommand, receiverData)
	if err != nil {
		return terminalNotice{}, errRelay
	}
	got, err := r.receiveNotice(ctx, exit)
	if err != nil {
		_ = r.receiverSession.close()
		return terminalNotice{}, errRelay
	}
	return got, nil
}
