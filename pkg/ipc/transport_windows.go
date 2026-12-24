//go:build windows

package ipc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"

	"github.com/Microsoft/go-winio"
	"golang.org/x/sys/windows"
)

const pipeBufferSize = 64 * 1024

func currentUserSID() (string, error) {
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return "", fmt.Errorf("ipc: resolve current user SID: %w", err)
	}
	return user.User.Sid.String(), nil
}

// DefaultEndpoint returns the per-user Windows named pipe endpoint.
func DefaultEndpoint() (string, error) {
	sid, err := currentUserSID()
	if err != nil {
		return "", err
	}
	return `\\.\pipe\insync-alt-syncd-` + sid, nil
}

// Listen creates a single-instance named pipe listener restricted to the current user SID.
func Listen(endpoint string) (net.Listener, error) {
	endpoint = strings.TrimSpace(endpoint)
	if endpoint == "" {
		return nil, errors.New("ipc: endpoint must not be empty")
	}

	probeTimeout := dialProbeTimeout
	if conn, err := winio.DialPipe(endpoint, &probeTimeout); err == nil {
		_ = conn.Close()
		return nil, ErrEndpointInUse
	} else if isPipeInUseError(err) {
		return nil, fmt.Errorf("%w: %v", ErrEndpointInUse, err)
	}

	sid, err := currentUserSID()
	if err != nil {
		return nil, err
	}
	sddl := "D:P(A;;GA;;;" + sid + ")"
	ln, err := winio.ListenPipe(endpoint, &winio.PipeConfig{
		SecurityDescriptor: sddl,
		MessageMode:        false,
		InputBufferSize:    pipeBufferSize,
		OutputBufferSize:   pipeBufferSize,
	})
	if err != nil {
		if isPipeExistsOrBusyError(err) {
			return nil, fmt.Errorf("%w: %v", ErrEndpointInUse, err)
		}
		return nil, err
	}
	return ln, nil
}

// Dial connects to the Windows named pipe at endpoint respecting ctx cancellation.
func Dial(ctx context.Context, endpoint string) (net.Conn, error) {
	endpoint = strings.TrimSpace(endpoint)
	if endpoint == "" {
		return nil, errors.New("ipc: endpoint must not be empty")
	}
	return winio.DialPipeContext(ctx, endpoint)
}

func isPipeInUseError(err error) bool {
	return errors.Is(err, windows.ERROR_PIPE_BUSY) ||
		errors.Is(err, windows.ERROR_ACCESS_DENIED) ||
		errors.Is(err, winio.ErrTimeout)
}

func isPipeExistsOrBusyError(err error) bool {
	return isPipeInUseError(err) ||
		errors.Is(err, windows.ERROR_ALREADY_EXISTS) ||
		errors.Is(err, windows.ERROR_FILE_EXISTS)
}
