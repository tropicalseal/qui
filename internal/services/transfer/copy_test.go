// Copyright (c) 2025-2026, s0up and the autobrr contributors.
// SPDX-License-Identifier: GPL-2.0-or-later

package transfer_test

import (
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/autobrr/qui/internal/services/transfer"
	"github.com/autobrr/qui/internal/testutil/qbtstub"
	"github.com/autobrr/qui/internal/testutil/sshtest"
)

const packPiece = 16 << 10

func newSeason(t *testing.T, sizes ...int) show {
	t.Helper()
	random := rand.New(rand.NewChaCha8([32]byte{byte(len(sizes))}))
	files := map[string][]byte{}
	content := make([]qbtstub.ContentFile, 0, len(sizes))
	for i, size := range sizes {
		data := make([]byte, size)
		for j := range data {
			data[j] = byte(random.Uint32())
		}
		name := fmt.Sprintf("Show.S01E%02d.mkv", i+1)
		files[name] = data
		content = append(content, qbtstub.ContentFile{Path: name, Data: data})
	}
	data, hash := qbtstub.NewContentTorrent(t, showName, packPiece, content...)
	return show{data: data, hash: hash, files: files}
}

func allPieces(n int) []byte {
	out := make([]byte, (n+7)/8)
	for piece := range n {
		out[piece/8] |= 0x80 >> (piece % 8)
	}
	return out
}

func fastCopy(c *transfer.Config) {
	c.ReadBytes = transfer.DefaultConfig().ReadBytes
	c.FlushBytes = 256 << 10
}

func readers(ranges []sshtest.ReadRange) int {
	conns := map[int]bool{}
	for _, read := range ranges {
		conns[read.Conn] = true
	}
	return len(conns)
}

func TestTransferCopiesABigFileInFourRanges(t *testing.T) {
	r := newRig(t, fastCopy)
	const size = 4<<20 + 3
	s := newSeason(t, size)
	r.seed(s)
	r.ssh.SetLatency(time.Millisecond)

	record := r.run(r.request(s))

	require.Equal(t, transfer.StateDone, record.State, record.FailureReason)
	require.Equal(t, contents(s, showName), tree(t, r.dstDir))
	require.Equal(t, allPieces(size/packPiece+1), record.Members[0].ProvenPieces)
	ranges := r.ssh.ReadRanges()
	require.Len(t, ranges, 4)
	require.Equal(t, 4, readers(ranges))
	slices.SortFunc(ranges, func(a, b sshtest.ReadRange) int { return int(a.From - b.From) })
	require.Zero(t, ranges[0].From)
	for i := 1; i < len(ranges); i++ {
		require.Equal(t, ranges[i-1].To, ranges[i].From, "range %d starts where range %d ends", i, i-1)
		require.Zero(t, ranges[i].From%packPiece, "range %d starts at a piece", i)
	}
	require.Equal(t, int64(size), ranges[3].To)
	require.GreaterOrEqual(t, r.ssh.MaxInFlight(), 16, "the ranges keep reads in flight")
}

func TestTransferCopiesManySmallFilesAtOnce(t *testing.T) {
	r := newRig(t, fastCopy)
	sizes := make([]int, 400)
	for i := range sizes {
		sizes[i] = 10<<10 + i
	}
	s := newSeason(t, sizes...)
	r.seed(s)
	r.ssh.SetLatency(2 * time.Millisecond)

	record := r.run(r.request(s))

	require.Equal(t, transfer.StateDone, record.State, record.FailureReason)
	require.Equal(t, contents(s, showName), tree(t, r.dstDir))
	total := 0
	for _, size := range sizes {
		total += size
	}
	require.Equal(t, allPieces((total+packPiece-1)/packPiece), record.Members[0].ProvenPieces)
	require.Equal(t, 4, readers(r.ssh.ReadRanges()))
	require.GreaterOrEqual(t, r.ssh.MaxInFlight(), 64, "many files are read at once")
	require.LessOrEqual(t, r.ssh.MaxInFlight(), 128, "at most 128 files are read at once")
}

func TestTransferPushKeepsWritesInFlight(t *testing.T) {
	r := newRigOn(t, onDisk, overSFTP, func(c *transfer.Config) {
		c.ReadBytes = transfer.DefaultConfig().ReadBytes
		c.FlushBytes = 4 << 20
	})
	r.dstSSH.SetFsync(true)
	const size, inFlight = 4<<20 + 3, 8
	s := newSeason(t, size)
	r.seed(s)
	r.dstSSH.HoldAnswersFromTheFirstWrite(inFlight)

	record := r.run(r.request(s))

	require.Equal(t, transfer.StateDone, record.State, record.FailureReason)
	require.Equal(t, contents(s, showName), tree(t, r.dstDir))
	require.Equal(t, allPieces(size/packPiece+1), record.Members[0].ProvenPieces)
	require.GreaterOrEqual(t, r.dstSSH.MaxInFlight(), inFlight, "the writes of a push overlap")
}

func TestTransferSplitsTheCopyOverTheStreamsOfEachSide(t *testing.T) {
	for _, tc := range []struct {
		name           string
		source, target side
		streams        int
		connections    int
	}{
		{name: "a pull takes the streams of the source", source: overSFTP, target: onDisk, streams: 8, connections: 2},
		{name: "a push takes the streams of the target", source: onDisk, target: overSFTP, streams: 6, connections: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRigOn(t, tc.source, tc.target, fastCopy)
			remote, server := r.source, r.ssh
			if tc.target == overSFTP {
				remote, server = r.target, r.dstSSH
			}
			_, err := r.db.ExecContext(t.Context(), `UPDATE instances SET transfer_streams = ?, ssh_connections = ? WHERE id = ?`,
				tc.streams, tc.connections, remote.ID)
			require.NoError(t, err)
			const size = 8<<20 + 3
			s := newSeason(t, size)
			r.seed(s)
			server.SetLatency(time.Millisecond)
			server.SetFsync(true)

			record := r.run(r.request(s))

			require.Equal(t, transfer.StateDone, record.State, record.FailureReason)
			require.Equal(t, contents(s, showName), tree(t, r.dstDir))
			require.Equal(t, allPieces(size/packPiece+1), record.Members[0].ProvenPieces)
			require.Equal(t, tc.connections, server.Accepts(), "qui opens as many connections as the setting allows")
			require.GreaterOrEqual(t, server.MaxInFlight(), 4*tc.streams, "each stream keeps calls in flight")
			if tc.source == overSFTP {
				ranges := r.ssh.ReadRanges()
				require.Len(t, ranges, tc.streams, "one range for each stream")
				require.Equal(t, tc.connections, readers(ranges))
			}
		})
	}
}

func TestTransferPushOpensTheSavePathOnEachConnectionAtOnce(t *testing.T) {
	r := newRigOn(t, onDisk, overSFTP, fastCopy)
	const streams = 8
	_, err := r.db.ExecContext(t.Context(), `UPDATE instances SET transfer_streams = ?, ssh_connections = ? WHERE id = ?`, streams, streams, r.target.ID)
	require.NoError(t, err)
	const size = 8<<20 + 3
	s := newSeason(t, size)
	r.seed(s)
	r.dstSSH.SetFsync(true)
	r.dstSSH.SetLatency(100 * time.Millisecond)

	record := r.run(r.request(s))

	require.Equal(t, transfer.StateDone, record.State, record.FailureReason)
	require.Equal(t, contents(s, showName), tree(t, r.dstDir))
	require.GreaterOrEqual(t, r.dstSSH.MaxAtOnce(sshtest.OpStat), streams, "each stream checks the save path at the same time, not one round trip after another")
}

func TestTransferHandlesTheFilesOfAPackAtOnce(t *testing.T) {
	const files = 8
	sizes := make([]int, files)
	for i := range sizes {
		sizes[i] = 64<<10 + i
	}
	for _, tc := range []struct {
		name           string
		source, target side
		server         func(*rig) *sshtest.Server
		ops            []sshtest.Op
	}{
		{name: "a push looks for, creates and places each file", source: onDisk, target: overSFTP,
			server: func(r *rig) *sshtest.Server { return r.dstSSH }, ops: []sshtest.Op{sshtest.OpLstat, sshtest.OpOpen, sshtest.OpFsync, sshtest.OpRemove}},
		{name: "a pull checks and removes each file on the source", source: overSFTP, target: onDisk,
			server: func(r *rig) *sshtest.Server { return r.ssh }, ops: []sshtest.Op{sshtest.OpLstat, sshtest.OpRemove}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRigOn(t, tc.source, tc.target, fastCopy)
			_, err := r.db.ExecContext(t.Context(), `UPDATE instances SET transfer_streams = 1`)
			require.NoError(t, err)
			s := newSeason(t, sizes...)
			r.seed(s)
			server := tc.server(r)
			server.SetFsync(true)
			server.SetLatency(100 * time.Millisecond)

			record := r.run(r.request(s))

			require.Equal(t, transfer.StateDone, record.State, record.FailureReason)
			require.Equal(t, contents(s, showName), tree(t, r.dstDir))
			for _, op := range tc.ops {
				require.GreaterOrEqual(t, server.MaxAtOnce(op), files, "qui sends the calls of op %d for all %d files at once", op, files)
			}
		})
	}
}

func TestTransferResumesACopyInSeveralRanges(t *testing.T) {
	r := newRig(t, func(c *transfer.Config) {
		c.ReadBytes = 256 << 10
		c.FlushBytes = 256 << 10
	})
	const size = 4<<20 + 3
	s := newSeason(t, size)
	r.seed(s)
	ids := make(chan int64, 1)
	var (
		mu            sync.Mutex
		once          sync.Once
		id            int64
		stopped       bool
		at            []byte
		writes, reads int
	)
	r.disk.onWrite = func(string) {
		mu.Lock()
		defer mu.Unlock()
		once.Do(func() { id = <-ids })
		if stopped {
			return
		}
		record, err := r.store.Get(t.Context(), id)
		require.NoError(t, err)
		if bits := record.Members[0].ProvenPieces; provenRanges(bits, size/packPiece+1) >= 2 {
			stopped, at = true, slices.Clone(bits)
			logged, _ := r.disk.log()
			writes, reads = len(logged), len(r.ssh.ReadRanges())
			r.cancel()
		}
	}

	started, err := r.svc.Start(t.Context(), r.request(s))
	require.NoError(t, err)
	ids <- started
	r.svc.Wait()
	require.True(t, stopped, "qui stopped the copy")
	r.restart()
	r.svc.Wait()

	record := r.get(started)
	require.Equal(t, transfer.StateDone, record.State, record.FailureReason)
	require.Equal(t, contents(s, showName), tree(t, r.dstDir))
	require.Equal(t, allPieces(size/packPiece+1), record.Members[0].ProvenPieces)
	logged, creates := r.disk.log()
	for name, n := range creates {
		require.Equal(t, 1, n, "qui made %s once, and wrote into it after the restart", name)
	}
	for _, w := range logged[writes:] {
		for piece := w.at / packPiece; piece <= (w.at+w.n-1)/packPiece; piece++ {
			require.False(t, proven(at, piece), "a write after the stop copies piece %d again", piece)
		}
	}
	for _, read := range r.ssh.ReadRanges()[reads:] {
		for piece := read.From / packPiece; piece <= (read.To-1)/packPiece; piece++ {
			require.False(t, proven(at, piece), "a read after the stop reads piece %d again", piece)
		}
	}
}

func TestTransferResumeClosesTheFilesOfEachTask(t *testing.T) {
	r := newRig(t)
	sizes := make([]int, 40)
	for i := range sizes {
		sizes[i] = 2*packPiece + 100
	}
	s := newSeason(t, sizes...)
	r.seed(s)
	r.disk.unconfirmed = true
	cancel := sync.OnceFunc(r.cancel)
	r.dst.OnAdd = func(string) { cancel() }

	id, err := r.svc.Start(t.Context(), r.request(s))
	require.NoError(t, err)
	r.svc.Wait()
	for name := range s.files {
		lose(t, filepath.Join(r.dstDir, showName, name+".qui-transfer-"+strconv.FormatInt(id, 10)), 20000, 50)
	}
	r.dst.OnAdd = nil
	r.disk.mostWriters = 0

	r.restart()
	r.svc.Wait()

	record := r.get(id)
	require.Equal(t, transfer.StateDone, record.State, record.FailureReason)
	require.Equal(t, contents(s, showName), tree(t, r.dstDir))
	require.Contains(t, logOf(record), "The check on homelab passed 41 of 81 pieces of the partial files.")
	require.Equal(t, 1, r.disk.mostWriters, "qui writes one file at a time")
}

func provenRanges(bits []byte, n int) int {
	quarters := map[int]bool{}
	for piece := range n {
		if proven(bits, int64(piece)) {
			quarters[piece*4/n] = true
		}
	}
	return len(quarters)
}

func TestTransferGivesTheRestOfAHeldStreamToAnIdleOne(t *testing.T) {
	const window = 256 << 10
	r := newRig(t, func(c *transfer.Config) {
		c.ReadBytes = window
		c.FlushBytes = window
	})
	_, err := r.db.ExecContext(t.Context(), `UPDATE instances SET transfer_streams = 2, ssh_connections = 2 WHERE id = ?`, r.source.ID)
	require.NoError(t, err)
	const size = 4 << 20
	s := newSeason(t, size)
	r.seed(s)
	held, taken := make(chan struct{}), make(chan struct{})
	release, noteTaken := sync.OnceFunc(func() { close(held) }), sync.OnceFunc(func() { close(taken) })
	t.Cleanup(release)
	r.disk.onWriteAt = func(_ string, at int64) {
		switch {
		case at == window:
			<-held
		case at >= 2*window && at < size/2:
			noteTaken()
		}
	}

	started, err := r.svc.Start(t.Context(), r.request(s))
	require.NoError(t, err)
	select {
	case <-taken:
	case <-time.After(30 * time.Second):
		t.Fatal("no idle stream took the rest of the held stream")
	}
	release()
	r.svc.Wait()

	record := r.get(started)
	require.Equal(t, transfer.StateDone, record.State, record.FailureReason)
	require.Equal(t, contents(s, showName), tree(t, r.dstDir))
	require.Equal(t, allPieces(size/packPiece), record.Members[0].ProvenPieces)
	writes, _ := r.disk.log()
	slices.SortFunc(writes, func(a, b diskWrite) int { return int(a.at - b.at) })
	next := int64(0)
	for _, w := range writes {
		require.Equal(t, next, w.at, "every byte is written once, in one write")
		next += w.n
	}
	require.Equal(t, int64(size), next)
}

func TestTransferAsksTheSourceAboutItsTorrentAfterTheCopyNotAtEachFlush(t *testing.T) {
	r := newRig(t, func(c *transfer.Config) {
		c.ReadBytes = packPiece
		c.FlushBytes = packPiece
	})
	const pieces = 64
	s := newSeason(t, pieces*packPiece)
	r.seed(s)

	record := r.run(r.request(s))

	require.Equal(t, transfer.StateDone, record.State, record.FailureReason)
	require.Equal(t, contents(s, showName), tree(t, r.dstDir))
	require.Equal(t, allPieces(pieces), record.Members[0].ProvenPieces)
	require.Less(t, r.src.Calls("torrents/files"), 8, "qui flushes %d times but reads the files of the source torrent only around the copy", pieces)
}

func TestTransferGoesOnWithFewerConnections(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit int
	}{
		{name: "a host that allows two connections", limit: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t, fastCopy)
			const size = 4<<20 + 3
			s := newSeason(t, size)
			r.seed(s)
			r.ssh.SetMaxConnections(tc.limit)

			record := r.run(r.request(s))

			require.Equal(t, transfer.StateDone, record.State, record.FailureReason)
			require.Equal(t, contents(s, showName), tree(t, r.dstDir))
			require.Equal(t, allPieces(size/packPiece+1), record.Members[0].ProvenPieces)
			ranges := r.ssh.ReadRanges()
			require.Len(t, ranges, 4, "the streams that the host refuses as connections run as channels")
			require.Equal(t, tc.limit, readers(ranges))
			require.Empty(t, tree(t, r.srcDir), "qui still reaches the source")
		})
	}
}

func TestTransferPushKeepsWritesInFlightFromWindowToWindow(t *testing.T) {
	r := newRigOn(t, onDisk, overSFTP, func(c *transfer.Config) {
		c.ReadBytes = packPiece
		c.FlushBytes = 4 << 20
	})
	const size = 1 << 20
	s := newSeason(t, size)
	r.seed(s)
	r.dstSSH.SetFsync(true)
	r.dstSSH.SetLatency(20 * time.Millisecond)

	record := r.run(r.request(s))

	require.Equal(t, transfer.StateDone, record.State, record.FailureReason)
	require.Equal(t, contents(s, showName), tree(t, r.dstDir))
	require.Equal(t, allPieces(size/packPiece), record.Members[0].ProvenPieces)
	require.GreaterOrEqual(t, r.dstSSH.MaxInFlight(), 10, "the writes of a window are still in flight when the next window goes out")
}

func TestTransferPushFsyncsEachFileOncePerCheckpoint(t *testing.T) {
	r := newRigOn(t, onDisk, overSFTP, func(c *transfer.Config) {
		c.ReadBytes = packPiece
		c.FlushBytes = 0
	})
	const size = 2 << 20
	s := newSeason(t, size, size+3)
	r.seed(s)
	r.dstSSH.SetFsync(true)

	record := r.run(r.request(s))

	require.Equal(t, transfer.StateDone, record.State, record.FailureReason)
	require.Equal(t, contents(s, showName), tree(t, r.dstDir))
	require.Equal(t, transfer.FlushConfirmed, record.FlushState)
	require.Equal(t, allPieces((2*size+3)/packPiece+1), record.Members[0].ProvenPieces)
	require.Equal(t, 2, r.dstSSH.Fsyncs(), "four streams write the two files, and the checkpoint at the end fsyncs each file once")
}

func TestTransferProvesPiecesAtEachCheckpointInterval(t *testing.T) {
	for _, tc := range []struct {
		name   string
		every  time.Duration
		proven bool
	}{
		{name: "an interval that passes at each window", every: time.Nanosecond, proven: true},
		{name: "an interval longer than the copy", every: time.Hour, proven: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t, func(c *transfer.Config) {
				c.FlushBytes = 0
				c.CheckpointEvery = tc.every
			})
			s := newBigShow(t)
			r.seed(s)
			ids := make(chan int64, 1)
			var (
				mu    sync.Mutex
				once  sync.Once
				id    int64
				count int
				at    []byte
			)
			r.disk.onWrite = func(string) {
				mu.Lock()
				defer mu.Unlock()
				once.Do(func() { id = <-ids })
				if count++; count == 20 {
					at = slices.Clone(r.get(id).Members[0].ProvenPieces)
				}
			}

			started, err := r.svc.Start(t.Context(), r.request(s))
			require.NoError(t, err)
			ids <- started
			r.svc.Wait()

			record := r.get(started)
			require.Equal(t, transfer.StateDone, record.State, record.FailureReason)
			require.Equal(t, contents(s, showName), tree(t, r.dstDir))
			require.Equal(t, tc.proven, slices.ContainsFunc(at, func(b byte) bool { return b != 0 }), "pieces proven before the 20th write")
		})
	}
}
