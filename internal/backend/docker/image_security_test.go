package docker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	composetypes "github.com/compose-spec/compose-go/v2/types"
	"github.com/docker/docker/client"
	"github.com/opencontainers/go-digest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/docker/imageexec"
	"github.com/manifest-network/fred/internal/backend/docker/tenantseccomp"
	"github.com/manifest-network/fred/internal/backend/shared"
)

const testImageID = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
const otherTestImageID = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

// fixtureImageID gives named mock image versions valid content-addressed IDs.
func fixtureImageID(seed string) string { return digest.FromString(seed).String() }

func newImageSecurityDockerClient(t *testing.T, handler func(*http.Request) (*http.Response, error)) *DockerClient {
	t.Helper()
	cli, err := client.NewClientWithOpts(client.WithHost("http://docker.invalid"), client.WithVersion("1.51"),
		client.WithHTTPClient(&http.Client{Transport: dockerReplayRoundTripFunc(func(req *http.Request) (*http.Response, error) {
			if strings.HasSuffix(req.URL.Path, "/version") {
				return imageSecurityResponse(http.StatusOK, `{"ApiVersion":"1.51"}`), nil
			}
			return handler(req)
		})}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = cli.Close() })
	return imageSecurityClientFromSDK(t, cli)
}

func imageSecurityClientFromSDK(t *testing.T, cli *client.Client) *DockerClient {
	t.Helper()
	httpClient := cli.HTTPClient()
	observer := new(daemonLaunchObserver)
	profiles := observedTenantSeccomp{source: tenantseccomp.Process()}
	httpClient.Transport = daemonContextTransport{next: httpClient.Transport, observer: observer, profiles: profiles}
	require.NoError(t, client.WithHTTPClient(httpClient)(cli))
	images, creator, err := imageexec.NewDockerRuntime(t.Context(), cli, profiles)
	require.NoError(t, err)
	return &DockerClient{client: newDockerSDKView(cli), images: images, creator: creator, launchObserver: observer, backendName: "image-security", tenantSeccomp: profiles}
}

func imageSecurityResponse(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body))}
}

func TestInspectImageRejectsReservedMetadata(t *testing.T) {
	for _, key := range []string{"fred.managed", "FrEd.image_reference", "traefik.enable", "TrAeFiK.http.routers.victim.rule", "com.docker.compose.oneoff", "CoM.DoCkEr.CoMpOsE.project"} {
		t.Run(key, func(t *testing.T) {
			cli := newImageSecurityDockerClient(t, func(req *http.Request) (*http.Response, error) {
				require.Contains(t, req.URL.Path, "/images/")
				data, err := json.Marshal(map[string]any{"Id": testImageID, "Os": "linux", "Architecture": "amd64", "Config": map[string]any{"Labels": map[string]string{key: "tenant-controlled"}}})
				require.NoError(t, err)
				return imageSecurityResponse(http.StatusOK, string(data)), nil
			})
			_, err := cli.AdmitImage(t.Context(), "tenant/app:latest")
			require.ErrorContains(t, err, "reserved label")
			require.ErrorContains(t, err, key)
			assert.NotContains(t, err.Error(), "tenant-controlled")
		})
	}
}

func TestImageCreationBoundariesRequireAdmittedImage(t *testing.T) {
	actions := map[string]func(*DockerClient) error{
		"passwd helper": func(cli *DockerClient) error {
			_, err := cli.readFileFromImage(t.Context(), imageexec.Image{}, "/etc/passwd", shared.ImageInspectionOrigin{})
			return err
		},
		"user resolution": func(cli *DockerClient) error {
			_, _, err := cli.ResolveImageUser(t.Context(), imageexec.Image{}, "app", shared.ImageInspectionOrigin{})
			return err
		},
		"volume owner helper": func(cli *DockerClient) error {
			_, _, err := cli.DetectVolumeOwner(t.Context(), imageexec.Image{}, []string{"/data"}, shared.ImageInspectionOrigin{})
			return err
		},
		"writable path helper": func(cli *DockerClient) error {
			_, err := cli.DetectWritablePaths(t.Context(), imageexec.Image{}, 1000, []string{"/var/lib"}, shared.ImageInspectionOrigin{})
			return err
		},
		"extraction helper": func(cli *DockerClient) error {
			return cli.ExtractImageContent(t.Context(), imageexec.Image{}, []string{"/data"}, t.TempDir(), 1024, 10, shared.ImageInspectionOrigin{})["/data"]
		},
	}
	for name, action := range actions {
		t.Run(name, func(t *testing.T) {
			creates := 0
			cli := newImageSecurityDockerClient(t, func(req *http.Request) (*http.Response, error) {
				if strings.Contains(req.URL.Path, "/images/") {
					return imageSecurityResponse(http.StatusOK, fmt.Sprintf(`{"Id":%q,"Os":"linux","Architecture":"amd64","Config":{"Labels":{"traefik.http.routers.victim.rule":"Host(victim.example)"}}}`, testImageID)), nil
				}
				creates++
				return nil, errors.New("unexpected Docker mutation")
			})
			require.ErrorIs(t, action(cli), imageexec.ErrInvalidImage)
			assert.Zero(t, creates, "reject before any container can inherit the image's router")
		})
	}
}

func TestImageInspectionHelperPinsInspectedImage(t *testing.T) {
	h := newInspectionHarness(t)
	h.execute(t, func(ctx context.Context, origin shared.ImageInspectionOrigin) error {
		session, err := h.client.openImageInspection(ctx, h.image, origin)
		require.NoError(t, err)
		actual := h.daemon.containers[session.containerID]
		assert.Equal(t, testImageID, actual.Config.Image)
		assert.Equal(t, testImageID, actual.Config.Labels[LabelImageID])
		assert.Equal(t, h.image.Reference(), actual.Config.Labels[LabelImageReference])
		assert.NotContains(t, actual.Config.Labels, LabelManaged)
		return session.close()
	})
}

func TestPreparedComposeProjectPreservesIntentAndPreventsRepull(t *testing.T) {
	params := baseProjectParams()
	mock := &mockDockerClient{InspectImageFn: func(context.Context, string) (*ImageInfo, error) { return &ImageInfo{ID: testImageID}, nil }}
	admitted, err := mock.AdmitImage(t.Context(), params.Stack.Services["web"].Image)
	require.NoError(t, err)
	params.ImageSetups["web"].Image = admitted
	project := buildTestComposeProject(t, params)
	before, err := json.Marshal(project)
	require.NoError(t, err)
	assert.Equal(t, "nginx:latest", project.Services["web"].Image, "builder retains desired reference")
	compose := &mockComposeExecutor{UpFn: func(_ context.Context, pinned *composetypes.Project, _ composeUpOpts) error {
		assert.Equal(t, testImageID, pinned.Services["web"].Image)
		assert.Equal(t, composetypes.PullPolicyNever, pinned.Services["web"].PullPolicy)
		assert.Equal(t, "nginx:latest", pinned.Services["web"].Labels[LabelImageReference])
		return nil
	}}
	compose.bindImages(mock.imageAdmitter())
	prepared, err := compose.PrepareProject(project, composeProjectImages(project, params.ImageSetups))
	require.NoError(t, err)
	require.NoError(t, compose.launch(t.Context(), prepared, composeUpOpts{}).err)
	after, err := json.Marshal(project)
	require.NoError(t, err)
	assert.JSONEq(t, string(before), string(after))
}

func TestInspectImageForSetupPinsUserAndFilesystemDiscovery(t *testing.T) {
	for _, explicitUser := range []bool{false, true} {
		t.Run(fmt.Sprintf("explicit user %t", explicitUser), func(t *testing.T) {
			ownerCalls, userCalls, writableCalls := 0, 0, 0
			mock := &mockDockerClient{
				InspectImageFn: func(_ context.Context, image string) (*ImageInfo, error) {
					assert.Equal(t, "tenant/app:latest", image)
					return &ImageInfo{ID: testImageID, Volumes: map[string]struct{}{"/data": {}}}, nil
				},
				ResolveImageUserFn: func(_ context.Context, image, user string) (int, int, error) {
					userCalls++
					assert.Equal(t, testImageID, image)
					assert.Equal(t, "app", user)
					return 1000, 1000, nil
				},
				DetectVolumeOwnerFn: func(_ context.Context, image string, _ []string) (int, int, error) {
					ownerCalls++
					assert.Equal(t, testImageID, image)
					return 1000, 1000, nil
				},
				DetectWritablePathsFn: func(_ context.Context, image string, uid int, _ []string) ([]string, error) {
					writableCalls++
					assert.Equal(t, testImageID, image)
					assert.Equal(t, 1000, uid)
					return []string{"/var/cache/app"}, nil
				},
			}
			b := newBackendForTest(mock, nil)
			var user string
			if explicitUser {
				user = "app"
			}
			setup, err := inspectImageForSetupForTest(t, b, t.Context(), "tenant/app:latest", user)
			require.NoError(t, err)
			assert.Equal(t, testImageID, setup.Image.ID())
			assert.Equal(t, 1, writableCalls)
			if explicitUser {
				assert.Equal(t, 1, userCalls)
				assert.Zero(t, ownerCalls)
			} else {
				assert.Equal(t, 1, ownerCalls)
				assert.Zero(t, userCalls)
			}
		})
	}
}
