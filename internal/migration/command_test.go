package migration

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/hmacauth"
)

const testCommandSecret = "test-migration-signing-key-long-enough"

func exampleSource(t *testing.T) RetainedSource {
	t.Helper()
	id, err := ParseID(uuid.NewString())
	require.NoError(t, err)
	return RetainedSource{
		Intent: Intent{Version: Version, MigrationID: id, Tenant: "tenant", ProviderUUID: uuid.NewString(),
			SourceLease: uuid.NewString(), PlacementRevision: 1, Source: Peer{Backend: "a", StorageID: uuid.NewString()},
			Destination: Peer{Backend: "b", StorageID: uuid.NewString()}, IntentSHA256: strings.Repeat("2", 64)},
		Generation: 0, RowSHA256: strings.Repeat("3", 64),
	}
}

func commandRequest(body []byte, path string, when time.Time) *http.Request {
	request := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	request.Header.Set(hmacauth.SignatureHeader, hmacauth.SignWithTime(testCommandSecret, http.MethodPost, path, body, when))
	return request
}

func TestCommandPhaseAndIssuer(t *testing.T) {
	keys, err := hmacauth.NewVerifyKeys(testCommandSecret, "")
	require.NoError(t, err)
	verifier, authority, err := NewBoundary(keys)
	require.NoError(t, err)
	_, other, err := NewBoundary(keys)
	require.NoError(t, err)
	src := exampleSource(t)
	id, err := src.Intent.Source.identity()
	require.NoError(t, err)
	path, err := backendidentity.BoundPath(id, PinPath)
	require.NoError(t, err)
	body, err := json.Marshal(src)
	require.NoError(t, err)
	req := commandRequest(body, path, time.Now())
	command, err := verifier.VerifyPin(req, body)
	require.NoError(t, err)
	_, err = verifier.VerifyAbortSource(req, body)
	require.Error(t, err)
	_, err = other.Pin(command)
	require.Error(t, err)
	_, err = authority.Pin(PinRetained{})
	require.Error(t, err)
	_, err = authority.Abort(AbortSource{})
	require.Error(t, err)
	// Re-check freshness after waiting for a contended journal.
	expired := command
	expired.pin.expires = time.Now().Add(-time.Second)
	_, err = authority.Pin(expired)
	require.Error(t, err)
	clear(body)
	snapshot, err := authority.Pin(command)
	require.NoError(t, err)
	require.Equal(t, src, snapshot)
}

func TestVerifyPinRequiresOneCanonicalEnvelope(t *testing.T) {
	keys, err := hmacauth.NewVerifyKeys(testCommandSecret, "")
	require.NoError(t, err)
	v, _, err := NewBoundary(keys)
	require.NoError(t, err)
	src := exampleSource(t)
	id, err := src.Intent.Source.identity()
	require.NoError(t, err)
	path, err := backendidentity.BoundPath(id, PinPath)
	require.NoError(t, err)
	body, err := json.Marshal(src)
	require.NoError(t, err)
	now := time.Now()
	for name, b := range map[string][]byte{
		"unknown":         append([]byte(`{"extra":1,`), body[1:]...),
		"duplicate":       append([]byte(`{"generation":0,`), body[1:]...),
		"alias":           bytes.Replace(body, []byte("generation"), []byte("Generation"), 1),
		"unbound default": bytes.Replace(body, []byte(`"generation":0,`), nil, 1),
		"extra object":    append(bytes.Clone(body), '{', '}'),
		"too big":         make([]byte, maxSourceCommandBytes+1),
	} {
		t.Run(name, func(t *testing.T) {
			c, err := v.VerifyPin(commandRequest(b, path, now), b)
			require.Error(t, err)
			require.Zero(t, c)
		})
	}
	wrong := strings.Replace(path, src.Intent.Source.StorageID, src.Intent.Destination.StorageID, 1)
	for _, r := range []*http.Request{
		nil, {}, commandRequest(body, wrong, now), commandRequest(body, path+"?x=1", now),
		commandRequest(body, path, now.Add(-2*commandLifetime)),
		commandRequest(body, path, now.Add(2*commandLifetime)),
		commandRequest([]byte("changed"), path, now),
	} {
		_, err = v.VerifyPin(r, body)
		require.Error(t, err)
	}
	r := commandRequest(body, path, now)
	r.Header.Add(hmacauth.SignatureHeader, r.Header.Get(hmacauth.SignatureHeader))
	_, err = v.VerifyPin(r, body)
	require.Error(t, err)
	_, _, err = NewBoundary(hmacauth.VerifyKeys{})
	require.Error(t, err)
}

func TestIntentKeyAndPeerSeparation(t *testing.T) {
	input := exampleSource(t)
	require.NoError(t, input.Validate())
	changed := input
	changed.Intent.IntentSHA256 = strings.Repeat("f", 64)
	require.Equal(t, input.Intent.Key(), changed.Intent.Key())
	changed.Intent.Tenant += "2"
	require.NotEqual(t, input.Intent.Key(), changed.Intent.Key())
	for _, modify := range []func(*RetainedSource){
		func(s *RetainedSource) { s.Intent.Version++ },
		func(s *RetainedSource) { s.Intent.MigrationID = ID{} },
		func(s *RetainedSource) { s.Intent.Source.Backend = s.Intent.Destination.Backend },
		func(s *RetainedSource) { s.Intent.Source.StorageID = s.Intent.Destination.StorageID },
		func(s *RetainedSource) { s.Intent.Source.StorageID = "bad" },
		func(s *RetainedSource) { s.Intent.Destination.Backend = " trailing " },
		func(s *RetainedSource) { s.Intent.PlacementRevision = 0 },
		func(s *RetainedSource) { s.Intent.Tenant = "" },
		func(s *RetainedSource) { s.Intent.IntentSHA256 = strings.Repeat("0", 64) },
		func(s *RetainedSource) { s.RowSHA256 = strings.Repeat("A", 64) },
		func(s *RetainedSource) { s.Generation = -1 },
	} {
		modified := input
		modify(&modified)
		require.Error(t, modified.Validate())
	}
}

func TestDecodeDigest(t *testing.T) {
	expected := sha256.Sum256([]byte("ordered manifest"))
	canonical := hex.EncodeToString(expected[:])
	got, ok := DecodeDigest(canonical)
	require.True(t, ok)
	require.Equal(t, expected, got)
	for _, bad := range []string{"", canonical[:62], canonical + "00", strings.Repeat("0", 64),
		strings.ToUpper(canonical), canonical[:63] + "z"} {
		got, ok := DecodeDigest(bad)
		require.False(t, ok)
		require.Zero(t, got)
	}
}
