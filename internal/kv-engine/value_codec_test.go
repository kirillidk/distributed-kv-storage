package kvengine

import (
	"math"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"

	enginev1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/engine/v1"
	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	"github.com/kirillidk/distributed-kv-storage/api/replication"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var compressionModes = []ValueCompression{CompressionNone, CompressionFlate}

func TestValueCompressionRoundTrip(t *testing.T) {
	random := rand.New(rand.NewPCG(52, 149))
	binary := make([]byte, 8192)
	for i := range binary {
		binary[i] = byte(random.Uint32())
	}
	for _, mode := range compressionModes {
		t.Run(string(mode), func(t *testing.T) {
			for _, test := range []struct {
				name, value string
				compresses  bool
			}{
				{"empty", "", false},
				{"binary", "\x00\xff\x80\r\n", false},
				{"below threshold", strings.Repeat("a", 1023), false},
				{"threshold", strings.Repeat("a", 1024), true},
				{"above threshold", strings.Repeat("a", 1025), true},
				{"compressible binary", strings.Repeat("\x00\xff\x80\r\n", 1000), true},
				{"incompressible", string(binary), false},
				{"maximum Set payload", strings.Repeat("a", replication.MaxPayloadSize-20-len("key")), true},
			} {
				t.Run(test.name, func(t *testing.T) {
					st, err := CreateMemoryStorageWithCompression(mode)
					require.NoError(t, err)
					require.NoError(t, st.Set("key", test.value, 0))
					entry := st.values["key"].value
					require.Equal(t, mode == CompressionFlate && test.compresses, entry.compressed)
					got, expiresAt, err := st.Get("key")
					require.NoError(t, err)
					require.Zero(t, expiresAt)
					require.Equal(t, test.value, got)

					logical, stored := st.valueBytes()
					require.Equal(t, uint64(len(test.value)), logical)
					require.Equal(t, uint64(len(entry.data)), stored)
					if entry.compressed {
						require.Less(t, stored, logical)
					} else {
						require.Equal(t, logical, stored)
					}
				})
			}
		})
	}
}

func TestReplayAcrossCompressionModes(t *testing.T) {
	const now = 1000
	value := strings.Repeat("record", 1024)
	counter := strings.Repeat("0", 2048) + "5"
	maximum := "9223372036854775807"
	type step struct {
		cmd     mutation
		want    mutationResult
		logical int
	}
	steps := []step{
		{mutation{kind: setEventMagic, key: []byte("payload"), value: []byte(value)}, mutationResult{success: true}, len(value)},
		{mutation{kind: setEventMagic, key: []byte("ttl"), value: []byte(value), expiresAt: now + 1}, mutationResult{success: true}, 2 * len(value)},
		{mutation{kind: addEventMagic, key: []byte("ttl"), value: []byte("ignored"), now: now}, mutationResult{}, 2 * len(value)},
		{mutation{kind: replaceEventMagic, key: []byte("missing"), value: []byte(value), now: now}, mutationResult{}, 2 * len(value)},
		{mutation{kind: deleteEventMagic, key: []byte("ttl"), now: now + 1}, mutationResult{}, 2 * len(value)},
		{mutation{kind: addEventMagic, key: []byte("ttl"), value: []byte("new"), now: now + 1, expiresAt: now + 60}, mutationResult{success: true}, len(value) + 3},
		{mutation{kind: replaceEventMagic, key: []byte("ttl"), value: []byte(value), now: now + 1, expiresAt: now + 60}, mutationResult{success: true}, 2 * len(value)},
		{mutation{kind: replaceEventMagic, key: []byte("ttl"), value: []byte(value), now: now + 1, expiresAt: now + 60}, mutationResult{success: true}, 2 * len(value)},
		{mutation{kind: incrEventMagic, key: []byte("ttl"), delta: 1, now: now + 1}, mutationResult{err: ErrNotANumber}, 2 * len(value)},
		{mutation{kind: deleteEventMagic, key: []byte("ttl"), now: now + 1}, mutationResult{success: true}, len(value)},
		{mutation{kind: setEventMagic, key: []byte("counter"), value: []byte(counter), expiresAt: now + 60}, mutationResult{success: true}, len(value) + len(counter)},
		{mutation{kind: incrEventMagic, key: []byte("counter"), delta: 2, now: now}, mutationResult{success: true, value: 7}, len(value) + 1},
		{mutation{kind: decrEventMagic, key: []byte("counter"), delta: 12, now: now}, mutationResult{success: true, value: -5}, len(value) + 2},
		{mutation{kind: setEventMagic, key: []byte("max"), value: []byte(maximum)}, mutationResult{success: true}, len(value) + 2 + len(maximum)},
		{mutation{kind: incrEventMagic, key: []byte("max"), delta: 1, now: now}, mutationResult{err: ErrOverflow}, len(value) + 2 + len(maximum)},
		{mutation{kind: decrEventMagic, key: []byte("max"), delta: math.MinInt64, now: now}, mutationResult{err: ErrOverflow}, len(value) + 2 + len(maximum)},
		{mutation{kind: incrEventMagic, key: []byte("missing"), delta: 1, now: now}, mutationResult{err: ErrKeyNotFound}, len(value) + 2 + len(maximum)},
		{mutation{kind: setEventMagic, key: []byte("expires"), value: []byte(value), expiresAt: now + 2}, mutationResult{success: true}, 2*len(value) + 2 + len(maximum)},
	}
	ctx := t.Context()
	var log []*enginev1.ApplyRequest
	var offset uint64
	for _, step := range steps {
		payload, err := encodeMutation(step.cmd)
		require.NoError(t, err)
		offset += uint64(len(payload))
		log = append(log, &enginev1.ApplyRequest{Offset: offset, Payload: payload})
	}
	var initialResults [][]byte
	for pass, mode := range []ValueCompression{CompressionNone, CompressionFlate, CompressionNone} {
		st, err := CreateMemoryStorageWithCompression(mode)
		require.NoError(t, err)
		// On later passes the clock is ahead of every event with an expiration.
		st.timeSource = &TestTimeSource{t: now + uint64(pass*1000)}
		s := newServer(st, st.timeSource)
		info := metricWithLabels(t, s.metrics, "kvengine_build_info", map[string]string{"version": buildVersion(), "compression": string(mode)})
		require.Equal(t, float64(1), info.GetGauge().GetValue())

		for i, req := range log {
			resp, err := s.Apply(ctx, req)
			require.NoError(t, err, "pass %d entry %d", pass, i)
			if pass == 0 {
				initialResults = append(initialResults, resp.GetResult())
			}
			require.Equal(t, initialResults[i], resp.GetResult())
			result, err := decodeMutationResult(resp.GetResult())
			require.NoError(t, err)
			require.Equal(t, steps[i].want, result)
			if i == 12 {
				require.Equal(t, uint64(now+60), st.values["counter"].expiresAt)
			}

			var wantStored int
			for _, entry := range st.values {
				wantStored += len(entry.value.data)
			}
			if mode == CompressionFlate {
				require.Less(t, wantStored, steps[i].logical)
			} else {
				require.Equal(t, steps[i].logical, wantStored)
			}
			duplicate, err := s.Apply(ctx, req)
			require.NoError(t, err)
			require.Equal(t, resp.GetResult(), duplicate.GetResult())
			position, err := s.GetOffset(ctx, &enginev1.GetOffsetRequest{})
			require.NoError(t, err)
			require.Equal(t, req.GetOffset(), position.GetOffset())
			assertGauge(t, s.metrics, "kvengine_value_logical_bytes", float64(steps[i].logical))
			assertGauge(t, s.metrics, "kvengine_value_stored_bytes", float64(wantStored))
		}
		v, err := s.Get(ctx, &kvv1.GetRequest{Key: []byte("payload")})
		require.NoError(t, err)
		require.Equal(t, value, string(v.GetValue()))
		v, err = s.Get(ctx, &kvv1.GetRequest{Key: []byte("max")})
		require.NoError(t, err)
		require.Equal(t, maximum, string(v.GetValue()))
		if pass > 0 {
			_, err = s.Get(ctx, &kvv1.GetRequest{Key: []byte("expires")})
			require.Equal(t, codes.NotFound, status.Code(err))
		}
	}
}

func TestCorruptStoredValueFailsApplyWithoutAdvancing(t *testing.T) {
	ctx := t.Context()
	for _, damage := range []struct {
		name   string
		modify func(storedValue) storedValue
	}{
		{"truncated", func(v storedValue) storedValue { v.data = v.data[:len(v.data)-1]; return v }},
		{"garbage", func(v storedValue) storedValue { v.data = "\xff"; return v }},
		{"extra trailing bytes", func(v storedValue) storedValue { v.data += "extra"; return v }},
		{"too much decoded data", func(v storedValue) storedValue { v.logicalSize--; return v }},
		{"too little decoded data", func(v storedValue) storedValue { v.logicalSize++; return v }},
	} {
		t.Run(damage.name, func(t *testing.T) {
			st := newMemoryStorage(CompressionFlate)
			s := CreateServer(st)
			set, err := encodeSetEvent([]byte("counter"), []byte(strings.Repeat("0", 2048)+"5"), 0)
			require.NoError(t, err)
			offset := uint64(len(set))
			last, err := s.Apply(ctx, &enginev1.ApplyRequest{Offset: offset, Payload: set})
			require.NoError(t, err)
			pristine := st.values["counter"]
			require.True(t, pristine.value.compressed)
			corrupt := pristine
			corrupt.value = damage.modify(corrupt.value)
			st.values["counter"] = corrupt
			_, _, err = st.Get("counter")
			require.ErrorIs(t, err, errCorruptValue)
			_, err = s.Get(ctx, &kvv1.GetRequest{Key: []byte("counter")})
			require.Equal(t, codes.Internal, status.Code(err))

			for _, kind := range []uint32{incrEventMagic, decrEventMagic} {
				payload, err := encodeMutation(mutation{kind: kind, key: []byte("counter"), delta: 1})
				require.NoError(t, err)
				_, err = s.Apply(ctx, &enginev1.ApplyRequest{Offset: offset + uint64(len(payload)), Payload: payload})
				require.Equal(t, codes.Internal, status.Code(err))
				require.Equal(t, offset, s.appliedOffset)
				require.Equal(t, corrupt, st.values["counter"])
			}
			duplicate, err := s.Apply(ctx, &enginev1.ApplyRequest{Offset: offset, Payload: set})
			require.NoError(t, err)
			require.Equal(t, last.GetResult(), duplicate.GetResult())
			assertGauge(t, s.metrics, "kvengine_applied_offset_bytes", float64(offset))
			assertGauge(t, s.metrics, "kvengine_value_logical_bytes", float64(pristine.value.logicalSize))
			assertGauge(t, s.metrics, "kvengine_value_stored_bytes", float64(len(pristine.value.data)))

			st.values["counter"] = pristine
			payload, err := encodeMutation(mutation{kind: decrEventMagic, key: []byte("counter"), delta: 1})
			require.NoError(t, err)
			resp, err := s.Apply(ctx, &enginev1.ApplyRequest{Offset: offset + uint64(len(payload)), Payload: payload})
			require.NoError(t, err)
			result, err := decodeMutationResult(resp.GetResult())
			require.NoError(t, err)
			require.Equal(t, int64(4), result.value)
		})
	}
}

func TestConcurrentCompressedReadsAndWrites(t *testing.T) {
	st := newMemoryStorage(CompressionFlate)
	values := []string{strings.Repeat("a", 4096), strings.Repeat("b", 4096)}
	require.NoError(t, st.Set("key", values[0], 0))
	var tasks sync.WaitGroup
	for _, value := range values {
		tasks.Go(func() {
			for range 100 {
				if err := st.Set("key", value, 0); err != nil {
					t.Error(err)
				}
				got, _, err := st.Get("key")
				if err != nil || (got != values[0] && got != values[1]) {
					t.Errorf("bad concurrent read: length %d, error %v", len(got), err)
				}
			}
		})
	}
	tasks.Wait()
}

func BenchmarkValueStorage(b *testing.B) {
	value := "{\"records\":[\"" + strings.Repeat("order:paid;", 744) + "\"]}"
	for _, mode := range compressionModes {
		b.Run("Write/"+string(mode), func(b *testing.B) {
			st := newMemoryStorage(mode)
			b.SetBytes(int64(len(value)))
			for b.Loop() {
				if err := st.Set("key", value, 0); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("Read/"+string(mode), func(b *testing.B) {
			st := newMemoryStorage(mode)
			if err := st.Set("key", value, 0); err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(len(value)))
			for b.Loop() {
				if _, _, err := st.Get("key"); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
