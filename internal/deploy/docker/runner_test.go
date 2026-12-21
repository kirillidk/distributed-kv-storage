package docker

import (
	"context"
	"io"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOwnedRejectsUnlabelledVolumeWithProjectName(t *testing.T) {
	const project = "kvctl-test"
	p := Project{Name: project, Owner: "expected", Run: func(_ context.Context, args, env []string, out, diag io.Writer) error {
		switch {
		case slices.Equal(args, []string{"volume", "ls", "--format", "{{.Name}}"}):
			_, err := io.WriteString(out, project+"_node-data\nanother-project_data\n")
			return err
		case args[0] == "volume" && args[1] == "inspect":
			require.Equal(t, project+"_node-data", args[len(args)-1])
			_, err := io.WriteString(out, "null\n")
			return err
		}
		require.Equal(t, "ls", args[1])
		return nil
	}}
	_, err := p.Owned(t.Context())
	require.ErrorContains(t, err, "belongs to another deployment")
}
