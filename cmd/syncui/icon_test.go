package main

import (
	"bytes"
	"encoding/binary"
	"image/png"
	"os"
	"testing"
)

func TestWindowsIconResources(t *testing.T) {
	ico, err := os.ReadFile("icon.ico")
	if err != nil {
		t.Fatalf("read icon.ico: %v", err)
	}
	if len(ico) < 6 {
		t.Fatalf("icon.ico too short: %d bytes", len(ico))
	}
	le := binary.LittleEndian
	if reserved, typ := le.Uint16(ico[0:]), le.Uint16(ico[2:]); reserved != 0 || typ != 1 {
		t.Fatalf("icon.ico header = (%d, %d), want (0, 1)", reserved, typ)
	}
	wantSizes := []int{16, 24, 32, 48, 64, 128, 256}
	count := int(le.Uint16(ico[4:]))
	if count != len(wantSizes) {
		t.Fatalf("icon.ico image count = %d, want %d", count, len(wantSizes))
	}
	if len(ico) < 6+16*count {
		t.Fatalf("icon.ico truncated directory")
	}
	for i, wantDim := range wantSizes {
		entry := ico[6+16*i:]
		w, h := int(entry[0]), int(entry[1])
		if w == 0 {
			w = 256
		}
		if h == 0 {
			h = 256
		}
		if w != wantDim || h != wantDim {
			t.Fatalf("icon.ico entry %d dims = %dx%d, want %dx%d", i, w, h, wantDim, wantDim)
		}
		sz := int(le.Uint32(entry[8:]))
		off := int(le.Uint32(entry[12:]))
		if sz <= 0 || off < 6+16*count || off+sz > len(ico) {
			t.Fatalf("icon.ico entry %d invalid bounds (off=%d, sz=%d, total=%d)", i, off, sz, len(ico))
		}
		cfg, err := png.DecodeConfig(bytes.NewReader(ico[off : off+sz]))
		if err != nil {
			t.Fatalf("icon.ico entry %d decode PNG: %v", i, err)
		}
		if cfg.Width != wantDim || cfg.Height != wantDim {
			t.Fatalf("icon.ico PNG %d dims = %dx%d, want %dx%d", i, cfg.Width, cfg.Height, wantDim, wantDim)
		}
	}

	for _, tc := range []struct {
		path        string
		wantMachine uint16
	}{
		{path: "rsrc_windows_amd64.syso", wantMachine: 0x8664},
		{path: "rsrc_windows_arm64.syso", wantMachine: 0xAA64},
	} {
		data, err := os.ReadFile(tc.path)
		if err != nil {
			t.Fatalf("read %s: %v", tc.path, err)
		}
		if len(data) < 60 {
			t.Fatalf("%s too short: %d bytes", tc.path, len(data))
		}
		machine := le.Uint16(data[0:])
		if machine != tc.wantMachine {
			t.Fatalf("%s COFF machine = 0x%04x, want 0x%04x", tc.path, machine, tc.wantMachine)
		}
		sections := le.Uint16(data[2:])
		if sections < 1 {
			t.Fatalf("%s NumberOfSections = %d, want >= 1", tc.path, sections)
		}
		secName := string(bytes.TrimRight(data[20:28], "\x00"))
		if secName != ".rsrc" {
			t.Fatalf("%s section 0 name = %q, want .rsrc", tc.path, secName)
		}
	}
}
