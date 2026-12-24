package ipc

import (
	"errors"
	"time"
)

const dialProbeTimeout = 150 * time.Millisecond

// ErrEndpointInUse is returned by Listen when an active daemon already owns the IPC endpoint.
var ErrEndpointInUse = errors.New("ipc: endpoint already in use")
