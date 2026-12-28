package chain

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
)

// Placement must not recover the broad client through a type assertion,
// embedding, an exported field or a pointer-only method.
func TestMigrationReaderSurface(t *testing.T) {
	typ := reflect.TypeFor[MigrationReader]()
	require.Equal(t, reflect.Struct, typ.Kind())
	for field := range typ.Fields() {
		require.False(t, field.IsExported() || field.Anonymous, field.Name)
	}
	for _, view := range []reflect.Type{typ, reflect.PointerTo(typ)} {
		var methods []string
		for method := range view.Methods() {
			methods = append(methods, method.Name)
		}
		require.Equal(t, []string{"LookupLeaseCreation", "ObservePendingPair"}, methods)
	}
}

func TestMigrationReaderBindsIssuingClient(t *testing.T) {
	f := newPendingFixture(t)
	ctx := t.Context()
	var absent *Client
	zero := absent.MigrationReader()
	require.Zero(t, zero)
	creation, err := zero.LookupLeaseCreation(ctx, f.query)
	require.ErrorIs(t, err, ErrInvalidCreationQuery)
	require.Zero(t, creation)

	other := (&Client{conn: f.client.conn, txService: f.client.txService, signerPool: f.client.signerPool}).MigrationReader()
	for _, r := range []MigrationReader{zero, other} {
		require.False(t, f.created.Matches(r, f.query))
		got, err := r.ObservePendingPair(ctx, f.created, f.plan)
		require.ErrorIs(t, err, ErrInvalidPendingQuery)
		require.Zero(t, got)
	}
	require.Zero(t, f.calls)
	reader := f.client.MigrationReader()
	require.True(t, f.created.Matches(reader, f.query))
	pair, err := reader.ObservePendingPair(ctx, f.created, f.plan)
	require.NoError(t, err)
	for _, r := range []MigrationReader{zero, other} {
		from, to, err := pair.CheckedLeases(r, f.created, f.plan)
		require.ErrorIs(t, err, ErrInvalidPendingQuery)
		require.Zero(t, from)
		require.Zero(t, to)
	}
	// A second issuer on the same connection can read the exact same
	// creation. Its own valid origin still cannot unlock this pair.
	otherOrigin, err := other.LookupLeaseCreation(ctx, f.query)
	require.NoError(t, err)
	require.True(t, otherOrigin.Matches(other, f.query))
	require.Equal(t, f.created.LeaseUUID(), otherOrigin.LeaseUUID())
	from, to, err := pair.CheckedLeases(other, otherOrigin, f.plan)
	require.ErrorIs(t, err, ErrInvalidPendingQuery)
	require.Zero(t, from)
	require.Zero(t, to)

	from, to, err = pair.CheckedLeases(f.client.MigrationReader(), f.created, f.plan)
	require.NoError(t, err)
	require.Equal(t, f.from, from)
	require.Equal(t, f.to, to)
	require.Equal(t, 5, f.calls)
}

// Even a self-consistent transaction result, block and query cannot
// select a network different from the provider's configured network.
func TestMigrationReaderUsesConfiguredChain(t *testing.T) {
	f := newCreationFixture(t)
	f.query.ChainID = "elsewhere-2"
	f.block.Header.ChainID = f.query.ChainID
	f.refuses(t, t.Context(), ErrInvalidCreationQuery, 0, 0)
	for _, pool := range []*SignerPool{nil, {}, {primary: &Signer{}}} {
		f.client.signerPool = pool
		f.refuses(t, t.Context(), ErrInvalidCreationQuery, 0, 0)
	}
}
