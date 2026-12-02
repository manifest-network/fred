package docker

import "github.com/manifest-network/fred/internal/backend/shared/manifest"

// parseFlatManifest admits a flat, single-service manifest through
// manifest.ParsePayload, the parser every provision and update uses, and
// returns its one service.
func parseFlatManifest(data []byte) (*manifest.Manifest, error) {
	stack, err := manifest.ParsePayload(data)
	if err != nil {
		return nil, err
	}
	return stack.Services[manifest.DefaultServiceName], nil
}
