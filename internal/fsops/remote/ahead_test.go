// Copyright (c) 2026, s0up and the autobrr contributors.
// SPDX-License-Identifier: GPL-2.0-or-later

package remote

import (
	"io"
	"math/rand/v2"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/autobrr/qui/internal/fsops"
)

func randomFile(t *testing.T, size int) (string, []byte) {
	t.Helper()
	data := make([]byte, size)
	random := rand.New(rand.NewChaCha8([32]byte{7}))
	for i := range data {
		data[i] = byte(random.Uint32())
	}
	name := remotePath(t.TempDir(), "file.bin")
	require.NoError(t, os.WriteFile(name, data, 0o600))
	return name, data
}

func TestOpenReadAhead_ReadsTheRangeAndNoByteMore(t *testing.T) {
	t.Parallel()

	file, data := randomFile(t, 1<<20)
	b, server := newBackend(t)
	server.SetLatency(2 * time.Millisecond)

	r, err := b.OpenReadAhead(t.Context(), file, 100_000, 300_000, 2<<20)
	require.NoError(t, err)
	got, err := io.ReadAll(r)
	require.NoError(t, err)
	require.NoError(t, r.Close())

	require.Equal(t, data[100_000:400_000], got)
	ranges := server.ReadRanges()
	require.Len(t, ranges, 1)
	require.Equal(t, int64(100_000), ranges[0].From)
	require.Equal(t, int64(400_000), ranges[0].To, "no read goes past the range")
	require.GreaterOrEqual(t, server.MaxInFlight(), 8, "the reads of the range overlap")
}

func TestOpenReadAhead_KeepsAtMostDepthInFlight(t *testing.T) {
	t.Parallel()

	file, data := randomFile(t, 512<<10)
	b, server := newBackend(t)
	server.SetLatency(2 * time.Millisecond)

	r, err := b.OpenReadAhead(t.Context(), file, 0, int64(len(data)), 64<<10)
	require.NoError(t, err)
	got, err := io.ReadAll(r)
	require.NoError(t, err)
	require.NoError(t, r.Close())

	require.Equal(t, data, got)
	require.Equal(t, 2, server.MaxInFlight(), "64 KiB ahead is two reads of 32 KiB")
}

func TestOpenReadAhead_EndsAShorterFileWithEOF(t *testing.T) {
	t.Parallel()

	file, data := randomFile(t, 100_000)
	b, _ := newBackend(t)

	r, err := b.OpenReadAhead(t.Context(), file, 0, 200_000, 2<<20)
	require.NoError(t, err)
	got := make([]byte, 200_000)
	n, err := io.ReadFull(r, got)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.NoError(t, r.Close())
	require.Equal(t, data, got[:n])
}

func TestOpenReadAhead_ReportsADropAsConnectionLost(t *testing.T) {
	t.Parallel()

	file, _ := randomFile(t, 1<<20)
	b, server := newBackend(t)
	server.SetLatency(50 * time.Millisecond)

	r, err := b.OpenReadAhead(t.Context(), file, 0, 1<<20, 2<<20)
	require.NoError(t, err)
	server.DropConnections()
	_, err = io.ReadAll(r)
	require.ErrorIs(t, err, fsops.ErrConnectionLost)
	_ = r.Close()
}

func TestOpenReadAhead_ClosesInTheMiddleOfTheRange(t *testing.T) {
	t.Parallel()

	file, data := randomFile(t, 1<<20)
	b, server := newBackend(t)
	server.SetLatency(2 * time.Millisecond)

	r, err := b.OpenReadAhead(t.Context(), file, 0, 1<<20, 256<<10)
	require.NoError(t, err)
	got := make([]byte, 100_000)
	_, err = io.ReadFull(r, got)
	require.NoError(t, err)
	require.NoError(t, r.Close())
	require.Equal(t, data[:100_000], got)
}
