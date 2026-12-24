//go:build windows

package ipc

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

func TestWindowsDefaultEndpointFormat(t *testing.T) {
	ep, err := DefaultEndpoint()
	if err != nil {
		t.Fatalf("DefaultEndpoint: %v", err)
	}
	const prefix = `\\.\pipe\insync-alt-syncd-S-1-`
	if !strings.HasPrefix(ep, prefix) {
		t.Fatalf("expected endpoint starting with %q, got %q", prefix, ep)
	}
}

func TestWindowsListenACLAndSingleInstance(t *testing.T) {
	ep := fmt.Sprintf(`\\.\pipe\insync-alt-test-%d-%d`, windows.GetCurrentProcessId(), time.Now().UnixNano())

	ln, err := Listen(ep)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer ln.Close()

	// Accept connections in the background (ignoring empty probe connections from the second Listen).
	accepted := make(chan error, 1)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				accepted <- err
				return
			}
			buf := make([]byte, 4)
			n, err := conn.Read(buf)
			if err != nil || n == 0 {
				_ = conn.Close()
				continue
			}
			_, err = conn.Write(buf[:n])
			_ = conn.Close()
			accepted <- err
			return
		}
	}()

	// Second Listen on the same active pipe must return ErrEndpointInUse.
	ln2, err := Listen(ep)
	if err == nil {
		_ = ln2.Close()
		t.Fatalf("expected second Listen on active pipe to fail with ErrEndpointInUse")
	}
	if !errors.Is(err, ErrEndpointInUse) {
		t.Fatalf("expected ErrEndpointInUse, got %v", err)
	}

	// Inspect the named pipe DACL via GetNamedSecurityInfo + GetExplicitEntriesFromAcl.
	userTok, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		t.Fatalf("GetTokenUser: %v", err)
	}
	currentSID := userTok.User.Sid.String()

	sd, err := windows.GetNamedSecurityInfo(ep, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		t.Fatalf("GetNamedSecurityInfo(%s): %v", ep, err)
	}
	dacl, defaulted, err := sd.DACL()
	if err != nil {
		t.Fatalf("sd.DACL: %v", err)
	}
	if dacl == nil {
		t.Fatalf("expected non-nil DACL (defaulted=%v)", defaulted)
	}

	control, _, err := sd.Control()
	if err != nil {
		t.Fatalf("sd.Control: %v", err)
	}
	if control&windows.SE_DACL_PROTECTED == 0 {
		t.Fatalf("expected SE_DACL_PROTECTED on pipe security descriptor, got control=0x%x", control)
	}

	advapi32 := windows.NewLazySystemDLL("advapi32.dll")
	var count uint32
	var entries *windows.EXPLICIT_ACCESS
	ret, _, _ := advapi32.NewProc("GetExplicitEntriesFromAclW").Call(
		uintptr(unsafe.Pointer(dacl)),
		uintptr(unsafe.Pointer(&count)),
		uintptr(unsafe.Pointer(&entries)),
	)
	if ret != 0 {
		t.Fatalf("GetExplicitEntriesFromAclW failed with code %d", ret)
	}
	defer windows.LocalFree(windows.Handle(unsafe.Pointer(entries)))

	if count == 0 {
		t.Fatalf("expected at least one explicit ACE in pipe DACL")
	}
	disallowedSIDs := map[string]bool{
		"S-1-1-0":      true, // World / Everyone
		"S-1-5-32-545": true, // BUILTIN\Users
		"S-1-5-11":     true, // Authenticated Users
		"S-1-5-7":      true, // Anonymous
	}

	convertSidToStringSid := advapi32.NewProc("ConvertSidToStringSidW")
	foundCurrentUser := false
	slice := unsafe.Slice(entries, count)
	for _, entry := range slice {
		if entry.Trustee.TrusteeForm != windows.TRUSTEE_IS_SID {
			t.Fatalf("unexpected trustee form: %d", entry.Trustee.TrusteeForm)
		}
		var sidStrPtr *uint16
		r1, _, callErr := convertSidToStringSid.Call(
			uintptr(entry.Trustee.TrusteeValue),
			uintptr(unsafe.Pointer(&sidStrPtr)),
		)
		if r1 == 0 {
			t.Fatalf("ConvertSidToStringSidW failed: %v", callErr)
		}
		sidStr := windows.UTF16PtrToString(sidStrPtr)
		_, _ = windows.LocalFree(windows.Handle(uintptr(unsafe.Pointer(sidStrPtr))))
		if disallowedSIDs[sidStr] {
			t.Fatalf("pipe DACL grants access to disallowed SID %s", sidStr)
		}
		if sidStr != currentSID {
			t.Fatalf("pipe DACL contains unexpected SID %s (want only %s)", sidStr, currentSID)
		}
		if entry.AccessMode != windows.GRANT_ACCESS && entry.AccessMode != windows.SET_ACCESS {
			t.Fatalf("unexpected ACE access mode %d for current user SID", entry.AccessMode)
		}
		const fileAllAccess = 0x001f01ff
		if entry.AccessPermissions&windows.GENERIC_ALL == 0 && entry.AccessPermissions&fileAllAccess != fileAllAccess {
			t.Fatalf("expected full pipe access for current user SID, got mask 0x%x", entry.AccessPermissions)
		}
		foundCurrentUser = true
	}
	if !foundCurrentUser {
		t.Fatalf("pipe DACL missing ACE for current user SID %s", currentSID)
	}

	// Verify Dial round-trip succeeds.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	conn, err := Dial(ctx, ep)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte("ping")); err != nil {
		t.Fatalf("conn.Write: %v", err)
	}
	resp := make([]byte, 4)
	if _, err := conn.Read(resp); err != nil {
		t.Fatalf("conn.Read: %v", err)
	}
	if string(resp) != "ping" {
		t.Fatalf("expected ping echo, got %q", string(resp))
	}
	if err := <-accepted; err != nil {
		t.Fatalf("server accept/echo error: %v", err)
	}
}
