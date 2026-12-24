package manifest

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestColumnAdditionRejectsMixedChangesAndFindsThreeAdds(t *testing.T) {
	current, err := Load("../../examples/column.yaml")
	require.NoError(t, err)
	desired, err := Load("../../examples/with-d.yaml")
	require.NoError(t, err)
	plan, err := ColumnAddition(current, desired)
	require.NoError(t, err)
	require.Equal(t, "d", plan.Column)
	require.Len(t, plan.Added, 3)
	require.Len(t, plan.Nodes, 3)
	for i, id := range []string{"shard-0-d", "shard-1-d", "shard-2-d"} {
		require.Equal(t, id, plan.Nodes[i].ID)
		require.Equal(t, id, plan.Added[i].Node.ID)
	}
	moved := desired.Canonical()
	moved.Nodes[0].Repl.ConnectAddr = "127.0.0.1:7777"
	_, err = ColumnAddition(current, &moved)
	require.Error(t, err)
	bad := desired.Canonical()
	bad.Shards[0].Replicas[0].Engine.Command = append(bad.Shards[0].Replicas[0].Engine.Command, "--bad")
	_, err = ColumnAddition(current, &bad)
	require.Error(t, err)
}

func TestColumnAdditionMatchesStableIDs(t *testing.T) {
	current, err := Load("../../examples/column.yaml")
	require.NoError(t, err)
	data, err := os.ReadFile("../../examples/with-d.yaml")
	require.NoError(t, err)
	// The new node sorts between existing members in each shard.
	desired := decodeCompact(t, strings.Replace(string(data), "    d:", "    aa:", 1))
	addition, err := ColumnAddition(current, desired)
	require.NoError(t, err)
	require.Equal(t, "aa", addition.Column)
	require.Len(t, addition.Added, 3)
	require.Equal(t, "shard-0-aa", addition.Added[0].Replica.NodeID)
}
