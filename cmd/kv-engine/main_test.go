package main

import (
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"runtime/debug"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMemoryFlagProcess(t *testing.T) {
	if os.Getenv("KV_ENGINE_TEST_CONFIG") == "" {
		return
	}
	cfg, err := parseEngineConfig(os.Args[3:])
	if err == nil {
		_, err = cfg.createStorage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	fmt.Printf("limit=%d\n", debug.SetMemoryLimit(-1))
	os.Exit(0)
}

func TestEngineMemoryAndCompressionFlags(t *testing.T) {
	envLimit := int64(37 * bytesPerMiB)
	for _, test := range []struct {
		name string
		args []string
		want int64
		fail string
	}{
		{name: "inherit environment", want: envLimit},
		{name: "compression only", args: []string{"--value-compression", "flate"}, want: envLimit},
		{name: "override environment", args: []string{"--memory-limit-mib", "64", "--value-compression", "none"}, want: 64 * bytesPerMiB},
		{name: "largest MiB", args: []string{"--memory-limit-mib", strconv.FormatInt(math.MaxInt64/bytesPerMiB, 10)}, want: math.MaxInt64 / bytesPerMiB * bytesPerMiB},
		{name: "zero", args: []string{"--memory-limit-mib", "0"}, fail: "positive integer"},
		{name: "negative", args: []string{"--memory-limit-mib", "-1"}, fail: "positive integer"},
		{name: "fraction", args: []string{"--memory-limit-mib", "0.5"}, fail: "positive integer"},
		{name: "overflow", args: []string{"--memory-limit-mib", strconv.FormatInt(math.MaxInt64/bytesPerMiB+1, 10)}, fail: "positive integer"},
		{name: "unknown mode", args: []string{"--value-compression", "gzip"}, fail: "expected none or flate"},
	} {
		t.Run(test.name, func(t *testing.T) {
			args := append([]string{"-test.run=^TestMemoryFlagProcess$", "--"}, test.args...)
			cmd := exec.CommandContext(t.Context(), os.Args[0], args...)
			cmd.Env = append(os.Environ(), "KV_ENGINE_TEST_CONFIG=1", "GOMEMLIMIT=37MiB")
			out, err := cmd.CombinedOutput()
			if test.fail != "" {
				var exit *exec.ExitError
				require.True(t, errors.As(err, &exit), "%s", out)
				require.Equal(t, 2, exit.ExitCode())
				require.Contains(t, string(out), test.fail)
				return
			}
			require.NoError(t, err, "%s", out)
			require.Equal(t, fmt.Sprintf("limit=%d", test.want), strings.TrimSpace(string(out)))
		})
	}
}
