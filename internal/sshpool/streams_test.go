// Copyright (c) 2026, s0up and the autobrr contributors.
// SPDX-License-Identifier: GPL-2.0-or-later

package sshpool

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pkg/sftp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/ssh"

	"github.com/autobrr/qui/internal/models"
	"github.com/autobrr/qui/internal/testutil/sshtest"
)

func entryOf(t *testing.T, pool *Pool, inst *models.Instance) *entry {
	t.Helper()

	pool.mu.Lock()
	defer pool.mu.Unlock()
	entry := pool.conns[inst.ID]
	require.NotNil(t, entry)
	return entry
}

type heldStart struct {
	entered chan struct{}
	release chan struct{}
	calls   atomic.Int32
}

func holdNextSFTPStart(t *testing.T, pool *Pool) *heldStart {
	t.Helper()

	h := &heldStart{entered: make(chan struct{}), release: make(chan struct{})}
	pool.newSFTP = func(ctx context.Context, client *ssh.Client, calls *sftpCalls) (*sftp.Client, error) {
		if h.calls.Add(1) == 1 {
			close(h.entered)
			<-h.release
		}
		return newSFTPClient(ctx, client, calls)
	}
	return h
}

type conns struct {
	clients []*sftp.Client
	err     error
}

func TestPoolClosesAChannelWhoseSFTPStartGetsNoAnswer(t *testing.T) {
	t.Parallel()

	hostKey := sshtest.NewSigner()
	server := sshtest.NewServer(t, hostKey, sshtest.ExecGNU)
	inst := pinnedInstanceAt(t, server.Addr)
	inst.SSHConnections = 1
	pool := poolFor(hostKey.PublicKey().Marshal(), inst)
	t.Cleanup(pool.Close)

	_, err := pool.SFTP(t.Context(), inst)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return server.OpenSessions() == 1 }, 5*time.Second, 20*time.Millisecond)
	pool.dialer.timeout = 200 * time.Millisecond
	server.SetSFTP(sshtest.SFTPStall)

	clients, err := pool.SFTPConns(t.Context(), inst, 2)
	require.NoError(t, err)
	require.Len(t, clients, 1, "the channel that got no answer is not handed out")
	require.Eventually(t, func() bool { return server.OpenSessions() == 1 }, 5*time.Second, 20*time.Millisecond,
		"qui closes the session of the channel on the host, and keeps the connection")
	_, err = clients[0].Getwd()
	require.NoError(t, err)
}

func TestPoolRetiresTheStreamsOverALoweredSetting(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	hostKey := sshtest.NewSigner()
	server := sshtest.NewServer(t, hostKey, sshtest.ExecGNU)
	inst := pinnedInstanceAt(t, server.Addr)
	pool := poolFor(hostKey.PublicKey().Marshal(), inst)
	t.Cleanup(pool.Close)

	clients, err := pool.SFTPConns(t.Context(), inst, 4)
	require.NoError(t, err)
	require.Equal(t, []int{1, 1, 1, 1}, streamsPerConnection(t, pool, inst, clients))

	inst.TransferStreams, inst.SSHConnections = 2, 1
	again, err := pool.SFTPConns(t.Context(), inst, 4)
	require.NoError(t, err)
	assert.Equal(t, []int{2}, streamsPerConnection(t, pool, inst, again), "the next caller gets the lowered setting")
	for _, client := range again {
		_, err := client.Stat(dir)
		require.NoError(t, err)
	}

	entry := entryOf(t, pool, inst)
	require.NoError(t, entry.lock(t.Context()))
	var retired []*extra
	for _, x := range entry.extras {
		if x.retired.Load() {
			retired = append(retired, x)
		}
	}
	entry.unlock()
	require.Len(t, retired, 3, "the three extra connections are over the setting")
	done := make(chan struct{})
	defer close(done)
	for _, x := range retired {
		x.lastUsed.Store(time.Now().Add(-retireIdle - time.Second).UnixNano())
		go x.keepalive(inst.ID, done, 20*time.Millisecond)
	}
	require.Eventually(t, func() bool {
		require.NoError(t, entry.lock(t.Context()))
		defer entry.unlock()
		return len(entry.extras) == 1
	}, 5*time.Second, 20*time.Millisecond, "a retired connection closes a minute after its last use, not ten")
	_, err = again[1].Stat(dir)
	require.NoError(t, err, "the channel within the setting stays open")
}

func TestPoolRunsCommandsWhileAnotherCallerOpensStreams(t *testing.T) {
	t.Parallel()

	hostKey := sshtest.NewSigner()
	server := sshtest.NewServer(t, hostKey, sshtest.ExecGNU)
	inst := pinnedInstanceAt(t, server.Addr)
	pool := poolFor(hostKey.PublicKey().Marshal(), inst)
	t.Cleanup(pool.Close)
	_, err := pool.SFTP(t.Context(), inst)
	require.NoError(t, err)
	held := holdNextSFTPStart(t, pool)

	opened := make(chan conns, 1)
	go func() {
		clients, err := pool.SFTPConns(t.Context(), inst, 2)
		opened <- conns{clients, err}
	}()
	<-held.entered

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	conn, err := pool.Exec(ctx, inst)
	require.NoError(t, err, "a command does not wait for the streams of another caller")
	_, err = conn.Output(ctx, Command{Name: "true"})
	require.NoError(t, err)

	close(held.release)
	r := <-opened
	require.NoError(t, r.err)
	assert.Len(t, r.clients, 2)
}

func TestPoolDropsTheStreamsThatOpenAcrossAnInvalidate(t *testing.T) {
	t.Parallel()

	hostKey := sshtest.NewSigner()
	server := sshtest.NewServer(t, hostKey, sshtest.ExecGNU)
	inst := pinnedInstanceAt(t, server.Addr)
	pool := poolFor(hostKey.PublicKey().Marshal(), inst)
	t.Cleanup(pool.Close)
	_, err := pool.SFTP(t.Context(), inst)
	require.NoError(t, err)
	held := holdNextSFTPStart(t, pool)

	opened := make(chan conns, 1)
	go func() {
		clients, err := pool.SFTPConns(t.Context(), inst, 2)
		opened <- conns{clients, err}
	}()
	<-held.entered
	pool.Invalidate(inst.ID)
	close(held.release)

	r := <-opened
	require.NoError(t, r.err)
	assert.Len(t, r.clients, 1, "the stream that opened with the old credentials is closed, not handed out")
	entry := entryOf(t, pool, inst)
	require.NoError(t, entry.lock(t.Context()))
	assert.Empty(t, entry.extras)
	entry.unlock()
}
