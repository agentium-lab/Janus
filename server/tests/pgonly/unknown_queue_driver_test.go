//go:build !race

package pgonly

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPGOnly_UnknownQueueDriverFailsFast guards the regression where an
// unrecognized JANUS_QUEUE_DRIVER value fell through the driver switch to the
// nats default, left the nats driver nil, and nil-panicked later inside the
// event-subscription wiring. Validation now happens before any dependency is
// opened, so this test needs no Postgres: the process must refuse to start
// with a clear fatal naming the knob, and must not panic.
func TestPGOnly_UnknownQueueDriverFailsFast(t *testing.T) {
	bin := buildJanusAPI(t)
	port := freePort(t)
	root := repoRoot(t)

	cmd := exec.Command(bin)
	cmd.Dir = root
	cmd.Env = append(os.Environ(),
		"JANUS_QUEUE_DRIVER=bogus-driver",
		"JANUS_PG_HOST=localhost", "JANUS_PG_PORT=5432",
		"JANUS_PG_USER=janus", "JANUS_PG_PASSWORD=janus",
		"JANUS_PG_DATABASE=janus_pgonly_unreachable", "JANUS_PG_SSLMODE=disable",
		"JANUS_AUTH_ENABLED=false",
		"JANUS_HTTP_HOST=localhost", fmt.Sprintf("JANUS_HTTP_PORT=%d", port),
		"JANUS_GRPC_PORT=0",
	)
	var out strings.Builder
	cmd.Stdout = &out
	cmd.Stderr = &out

	err := cmd.Run()
	require.Error(t, err, "server must refuse to start with an unknown queue.driver; log:\n%s", out.String())
	assert.NotContains(t, out.String(), "panic:", "must fail fast with a config error, not panic; log:\n%s", out.String())
	assert.Contains(t, out.String(), "queue.driver", "fatal must name the offending knob; log:\n%s", out.String())
}
