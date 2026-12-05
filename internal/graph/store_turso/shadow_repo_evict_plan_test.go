package store_turso

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestShadowEvictionSeeksTheFrozenKeys(t *testing.T) {
	s := openPayloadStore(t)
	withLiveStoreNodeStats(t, s)
	edges := planOf(t, s, shadowEvictEdgesSQL, `[1,2,3]`, 0)
	require.Contains(t, edges, "SEARCH edges USING INTEGER PRIMARY KEY")
	nodes := planOf(t, s, shadowEvictNodesSQL, `["one","two"]`, 0, "fixture")
	require.Contains(t, nodes, "view_gen=? AND id=?")
	require.Contains(t, nodes, "SEARCH nodes USING INTEGER PRIMARY KEY")
}

func TestContractReceiptMembershipSeeksTheRequestedKeys(t *testing.T) {
	s := openPayloadStore(t)
	plan := planOf(t, s, contractBoundaryReceiptsForKeysSQL, `["one","two"]`, 0, "lookup", 32)
	require.Contains(t, plan, "view_gen=? AND key_kind=? AND lookup_key=?")
	require.Contains(t, plan, "view_gen=? AND repo_prefix=? AND checkout_id=? AND file_path=?")
}

func TestEdgeBatchReadsSeekTheRequestedEndpoints(t *testing.T) {
	s := openPayloadStore(t)
	for _, endpoint := range []string{"from_id", "to_id"} {
		plan := planOf(t, s, edgesByEndpointQuery(lookupEdgeCols, endpoint), `["one","two"]`, 0)
		require.Contains(t, plan, "view_gen=? AND "+endpoint+"=?")
	}
}
