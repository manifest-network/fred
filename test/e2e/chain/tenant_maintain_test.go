//go:build integration

package chain

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestMaintenanceCommand_ReplacedOnlyWhenItDidNotRun pins when Tenant.maintain
// gives up a command for a new one. It needs no provider: the answers and the
// release history are given to it.
func TestMaintenanceCommand_ReplacedOnlyWhenItDidNotRun(t *testing.T) {
	const (
		invalidState = `{"error":"invalid state for update","code":409}`
		busy         = `{"error":"lease is already undergoing a lifecycle operation","code":409}`
		deferred     = `{"error":"service temporarily unavailable","code":503}`

		// The lease's last release before the command, the release the
		// command appends when it runs, and the one a deployment after a
		// failed update appends.
		before    = "2@2026-12-03T10:00:00Z"
		own       = "3@2026-12-03T10:00:05Z"
		recovered = "4@2026-12-03T10:00:12Z"
	)
	// step is one attempt: the provider's answer and the last release of the
	// history when it arrives. Status 0 is an attempt that got no answer; an
	// empty last is a history that cannot be read.
	type step struct {
		status   int
		answer   string
		last     string
		replaced bool
	}
	history := func(last string) func() (string, bool) {
		return func() (string, bool) { return last, last != "" }
	}

	for _, tc := range []struct {
		name    string
		started string
		steps   []step
	}{
		{
			// The backend refused the command while the previous one's
			// completion was on its way: nothing ran (ENG-2251).
			name:    "refused before running",
			started: before,
			steps:   []step{{http.StatusConflict, invalidState, before, true}},
		},
		{
			name:    "refused before running, after the provider called the lease busy",
			started: before,
			steps: []step{
				{http.StatusConflict, busy, before, false},
				{http.StatusConflict, invalidState, before, true},
			},
		},
		{
			// The new command is refused the same way: it is replaced too.
			name:    "refused before running, twice",
			started: before,
			steps: []step{
				{http.StatusConflict, invalidState, before, true},
				{http.StatusConflict, invalidState, before, true},
			},
		},
		{
			// The update ran and failed, and the provider learned it before
			// it had the backend's acceptance: the first answer is the same
			// 409, but the command's release is in the history.
			name:    "ran and failed before the first answer",
			started: before,
			steps:   []step{{http.StatusConflict, invalidState, own, false}},
		},
		{
			// After the failure the provider deployed the lease again, so the
			// history ends in an active release. The command ran all the
			// same.
			name:    "ran and failed, then the lease was deployed again",
			started: before,
			steps: []step{
				{http.StatusConflict, invalidState, own, false},
				{http.StatusConflict, invalidState, recovered, false},
			},
		},
		{
			name:    "ran and failed, and the lease was deployed again before the history was first read",
			started: before,
			steps:   []step{{http.StatusConflict, invalidState, recovered, false}},
		},
		{
			// No history can come back to where it was, but the helper does
			// not depend on that: one sight of a moved history is final.
			name:    "a history that moved is never trusted again",
			started: before,
			steps: []step{
				{http.StatusConflict, invalidState, own, false},
				{http.StatusConflict, invalidState, before, false},
			},
		},
		{
			name:    "the history cannot be read, then can",
			started: before,
			steps: []step{
				{http.StatusConflict, invalidState, "", false},
				{http.StatusConflict, invalidState, before, true},
			},
		},
		{
			name:    "the history could not be read before the command was sent",
			started: "",
			steps:   []step{{http.StatusConflict, invalidState, before, false}},
		},
		{
			name:    "busy is not an end",
			started: before,
			steps:   []step{{http.StatusConflict, busy, before, false}},
		},
		{
			name:    "an earlier attempt got no answer",
			started: before,
			steps: []step{
				{0, "", before, false},
				{http.StatusConflict, invalidState, before, false},
			},
		},
		{
			name:    "an earlier attempt was deferred",
			started: before,
			steps: []step{
				{http.StatusServiceUnavailable, deferred, before, false},
				{http.StatusConflict, invalidState, before, false},
			},
		},
		{
			name:    "accepted",
			started: before,
			steps:   []step{{http.StatusAccepted, `{"status":"updating"}`, before, false}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			command := newMaintenanceCommand("update", history(tc.started))
			for i, s := range tc.steps {
				key := command.key
				replaced := false
				if s.status == 0 {
					command.unanswered()
				} else {
					replaced = command.answered(s.status, s.answer, history(s.last))
				}
				require.Equal(t, s.replaced, replaced, "attempt %d", i+1)
				if s.replaced {
					require.NotEqual(t, key, command.key, "attempt %d: the next attempt must be a new command", i+1)
				} else {
					require.Equal(t, key, command.key, "attempt %d: the key must be kept", i+1)
				}
			}
		})
	}

	t.Run("a restart is not ended by an update's answer", func(t *testing.T) {
		command := newMaintenanceCommand("restart", history(before))
		require.False(t, command.answered(http.StatusConflict, invalidState, history(before)))
		require.True(t, command.answered(http.StatusConflict, `{"error":"invalid state for restart","code":409}`, history(before)))
	})

	t.Run("the history is not read for an answer that cannot end the command", func(t *testing.T) {
		command := newMaintenanceCommand("update", history(before))
		unexpected := func() (string, bool) {
			t.Error("the history was read")
			return "", false
		}
		command.answered(http.StatusConflict, busy, unexpected)
		command.answered(http.StatusAccepted, `{"status":"updating"}`, unexpected)
		command.answered(http.StatusConflict, invalidState, unexpected)
	})
}
