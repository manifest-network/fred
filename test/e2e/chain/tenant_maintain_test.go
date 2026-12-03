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
	)
	type attempt struct {
		// status 0 is an attempt that got no answer.
		status int
		answer string
	}
	history := func(last string) func() (string, bool) {
		return func() (string, bool) { return last, true }
	}
	unreadable := func() (string, bool) { return "", false }

	for _, tc := range []struct {
		name string
		// earlier are the answers to the key before the one under test.
		earlier     []attempt
		answer      attempt
		lastRelease func() (string, bool)
		replaced    bool
	}{
		{
			// The backend refused the command while the previous one's
			// completion was on its way: nothing ran (ENG-2251).
			name:        "refused before running",
			answer:      attempt{http.StatusConflict, invalidState},
			lastRelease: history("active"),
			replaced:    true,
		},
		{
			name:        "refused before running, after the provider called the lease busy",
			earlier:     []attempt{{http.StatusConflict, busy}},
			answer:      attempt{http.StatusConflict, invalidState},
			lastRelease: history("active"),
			replaced:    true,
		},
		{
			// The update ran and failed, and the provider learned it before
			// it had the backend's acceptance: the first answer is the same
			// 409, but the history ends in the failed release.
			name:        "ran and failed before the first answer",
			answer:      attempt{http.StatusConflict, invalidState},
			lastRelease: history("failed"),
		},
		{
			name:        "still running",
			answer:      attempt{http.StatusConflict, invalidState},
			lastRelease: history("deploying"),
		},
		{
			name:        "the history cannot be read",
			answer:      attempt{http.StatusConflict, invalidState},
			lastRelease: unreadable,
		},
		{
			name:        "busy is not an end",
			answer:      attempt{http.StatusConflict, busy},
			lastRelease: history("active"),
		},
		{
			name:        "an earlier attempt got no answer",
			earlier:     []attempt{{}},
			answer:      attempt{http.StatusConflict, invalidState},
			lastRelease: history("active"),
		},
		{
			name:        "an earlier attempt was deferred",
			earlier:     []attempt{{http.StatusServiceUnavailable, `{"error":"service temporarily unavailable","code":503}`}},
			answer:      attempt{http.StatusConflict, invalidState},
			lastRelease: history("active"),
		},
		{
			name:        "accepted",
			answer:      attempt{http.StatusAccepted, `{"status":"updating"}`},
			lastRelease: history("active"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			command := newMaintenanceCommand("update")
			key := command.key
			record := func(a attempt, lastRelease func() (string, bool)) bool {
				if a.status == 0 {
					command.unanswered()
					return false
				}
				return command.answered(a.status, a.answer, lastRelease)
			}
			for _, a := range tc.earlier {
				require.False(t, record(a, history("active")))
				require.Equal(t, key, command.key)
			}

			require.Equal(t, tc.replaced, record(tc.answer, tc.lastRelease))
			if tc.replaced {
				require.NotEqual(t, key, command.key, "the next attempt must be a new command")
				// The new command starts with no answers of its own.
				require.True(t, record(attempt{http.StatusConflict, invalidState}, history("active")))
				return
			}
			require.Equal(t, key, command.key, "the key must be kept")
		})
	}

	t.Run("a restart is not ended by an update's answer", func(t *testing.T) {
		command := newMaintenanceCommand("restart")
		require.False(t, command.answered(http.StatusConflict, invalidState, history("active")))
		require.True(t, command.answered(http.StatusConflict, `{"error":"invalid state for restart","code":409}`, history("active")))
	})
}
