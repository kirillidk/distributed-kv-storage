package manifest

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestColumnAdditionRejectsMixedChangesAndFindsThreeAdds(t *testing.T) {
	current, err := Load("../../examples/final/column.yaml")
	require.NoError(t, err)
	desired, err := Load("../../examples/final/with-d.yaml")
	require.NoError(t, err)
	plan, err := ColumnAddition(current, desired)
	require.NoError(t, err)
	require.Equal(t, "d", plan.Column)
	require.Len(t, plan.Added, 3)
	require.Equal(t, "shard-0-2-d", plan.Node.ID)
	bad := desired.Canonical()
	bad.Shards[0].Replicas[0].Engine.Command = append(bad.Shards[0].Replicas[0].Engine.Command, "--bad")
	_, err = ColumnAddition(current, &bad)
	require.Error(t, err)
}
