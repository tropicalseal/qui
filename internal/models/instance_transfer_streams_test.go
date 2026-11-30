// Copyright (c) 2026, s0up and the autobrr contributors.
// SPDX-License-Identifier: GPL-2.0-or-later

package models

import (
	"os"
	"regexp"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const instanceTypesPath = "../../web/src/types/instances.ts"

func TestTheInstanceFormHasTheTransferStreamLimits(t *testing.T) {
	t.Parallel()

	source, err := os.ReadFile(instanceTypesPath)
	require.NoError(t, err)
	for name, most := range map[string]int{"MAX_TRANSFER_STREAMS": MaxTransferStreams, "MAX_SSH_CONNECTIONS": MaxSSHConnections} {
		limit := regexp.MustCompile(`export const ` + name + ` = (\d+)\b`).FindSubmatch(source)
		require.NotNil(t, limit, "%s is in %s", name, instanceTypesPath)
		got, err := strconv.Atoi(string(limit[1]))
		require.NoError(t, err)
		assert.Equal(t, most, got, "the form takes the same range as the API for %s", name)
	}
}
