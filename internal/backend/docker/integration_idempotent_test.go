//go:build integration

package docker

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/docker/docker/api/types/container"
	dockerclient "github.com/docker/docker/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newTestDockerClient returns a DockerClient wired to the real daemon and
// registers test cleanup to close it. Per-container cleanup is the caller's
// responsibility via forceRemove.
func newTestDockerClient(t *testing.T) *DockerClient {
	t.Helper()
	d, err := NewDockerClient(t.Context(), "", fmt.Sprintf("test-%s-%d", t.Name(), time.Now().UnixNano()))
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := d.Ping(ctx); err != nil {
		t.Skip("Docker not available:", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	return d
}

// forceRemove best-effort cleans up a raw container ID.
func forceRemove(t *testing.T, d *DockerClient, containerID string) {
	t.Helper()
	if containerID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := d.client.ContainerRemove(ctx, containerID, container.RemoveOptions{Force: true}); err != nil {
		if !dockerclient.IsErrNotFound(err) {
			t.Logf("cleanup: failed to remove container %s: %v", containerID, err)
		}
	}
}

// TestIntegration_Docker_RemoveContainer_Concurrent verifies that concurrent
// RemoveContainer calls against the same container all return nil and leave
// the container physically gone. The new waitForContainerGone path in the
// "removal in progress" branch ensures no caller sees nil while a bind mount
// is still active.
func TestIntegration_Docker_RemoveContainer_Concurrent(t *testing.T) {
	d := newTestDockerClient(t)
	ctx := context.Background()

	// Pull a small image we can create and destroy quickly.
	require.NoError(t, pullImageForTest(t, d, ctx, "busybox:latest", 60*time.Second))

	// The container is only what gets removed: the raw SDK creates it, as in
	// TestIntegration_Docker_RemoveContainer_RemovesAnonymousVolumes.
	created, err := newImageSecurityFixtureClient(t).ContainerCreate(ctx,
		&container.Config{Image: "busybox:latest", Cmd: []string{"sleep", "3600"}},
		&container.HostConfig{}, nil, nil,
		fmt.Sprintf("fred-remove-concurrent-%d", time.Now().UnixNano()))
	require.NoError(t, err)
	containerID := created.ID
	defer forceRemove(t, d, containerID)

	require.NoError(t, d.StartContainer(ctx, containerID, 30*time.Second))

	const goroutines = 5
	var wg sync.WaitGroup
	errs := make([]error, goroutines)
	start := make(chan struct{})
	for i := range goroutines {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			errs[idx] = d.RemoveContainer(ctx, containerID)
		}(i)
	}
	close(start)
	wg.Wait()

	for i, e := range errs {
		assert.NoError(t, e, "goroutine %d: RemoveContainer should return nil (idempotent)", i)
	}

	// Container must actually be gone — not merely "removal acknowledged".
	_, inspectErr := d.client.ContainerInspect(ctx, containerID)
	require.Error(t, inspectErr)
	assert.True(t, dockerclient.IsErrNotFound(inspectErr), "container should be fully gone, got: %v", inspectErr)
}
