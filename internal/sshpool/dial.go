// Copyright (c) 2026, s0up and the autobrr contributors.
// SPDX-License-Identifier: GPL-2.0-or-later

package sshpool

import (
	"context"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/autobrr/qui/internal/models"
)

const (
	dialsAtOnce = 3
	dialGrace   = 5 * time.Second
)

type dialed struct {
	x   *extra
	err error
}

func (p *Pool) dialEach(ctx context.Context, row *models.Instance, entry *entry, gen, n int) ([]*extra, []error) {
	var conns []*extra
	var errs []error
	for n > 0 {
		wave := min(n, dialsAtOnce)
		n -= wave
		results := make(chan dialed, wave)
		for range wave {
			go func() {
				x := &extra{own: true}
				x.calls = &sftpCalls{answered: x.touch}
				var err error
				x.client, x.sftp, err = p.open(ctx, row, x.calls)
				results <- dialed{x: x, err: err}
			}()
		}
		got, failed, left := gather(results, wave, p.grace)
		conns = append(conns, got...)
		errs = append(errs, failed...)
		if left > 0 {
			entry.hold()
			entry.dialing += left
			entry.unlock()
			go p.adopt(ctx, row.ID, entry, gen, results, left)
		}
		if left > 0 || len(failed) > 0 {
			break
		}
	}
	return conns, errs
}

func gather(results <-chan dialed, n int, grace time.Duration) (got []*extra, errs []error, left int) {
	timer := time.NewTimer(grace)
	defer timer.Stop()
	for left = n; left > 0; left-- {
		select {
		case d := <-results:
			if d.err != nil {
				errs = append(errs, d.err)
			} else {
				got = append(got, d.x)
			}
		case <-timer.C:
			return got, errs, left
		}
	}
	return got, errs, 0
}

func (p *Pool) adopt(ctx context.Context, instanceID int, entry *entry, gen int, results <-chan dialed, left int) {
	for range left {
		d := <-results
		entry.hold()
		switch {
		case entry.gen != gen || p.isClosed():
			if d.err == nil {
				d.x.close()
			}
		case d.err != nil:
			entry.dialing--
			if ctx.Err() == nil {
				entry.limitConnections()
			}
		default:
			entry.dialing--
			entry.add(instanceID, []*extra{d.x})
		}
		entry.unlock()
		log.Debug().Int("instanceID", instanceID).Err(d.err).Msg("sshpool: a late connection finished")
	}
}

func (e *entry) limitConnections() {
	e.connRoom = min(e.connRoom, e.connections()+e.dialing)
}
