package credentials

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/zalando/go-keyring"
)

type fakeKeyringBackend struct {
	data    map[string]string
	getErr  error
	setErr  error
	getCall int
	setCall int
	lastSet struct {
		service  string
		user     string
		password string
	}
}

func newFakeKeyring() *fakeKeyringBackend {
	return &fakeKeyringBackend{
		data: make(map[string]string),
	}
}

func (f *fakeKeyringBackend) Get(service, user string) (string, error) {
	f.getCall++
	if f.getErr != nil {
		return "", f.getErr
	}
	v, ok := f.data[service+"\x00"+user]
	if !ok {
		return "", keyring.ErrNotFound
	}
	return v, nil
}

func (f *fakeKeyringBackend) Set(service, user, password string) error {
	f.setCall++
	if f.setErr != nil {
		return f.setErr
	}
	f.lastSet.service = service
	f.lastSet.user = user
	f.lastSet.password = password
	f.data[service+"\x00"+user] = password
	return nil
}

func TestVault_RoundTripLargePayloadAndAtomicReload(t *testing.T) {
	dir := t.TempDir()
	vaultPath := filepath.Join(dir, "nested", "credentials.enc")
	fk := newFakeKeyring()
	kp := newFallbackKeyProvider(dir, defaultKeyringService, defaultKeyringUser, fk, func(string) (string, bool) {
		return "", false
	})

	v, err := OpenVault(vaultPath, kp)
	if err != nil {
		t.Fatalf("OpenVault failed: %v", err)
	}
	if v.KeySource() != "keyring" {
		t.Fatalf("expected key source %q, got %q", "keyring", v.KeySource())
	}
	if fk.setCall != 1 {
		t.Fatalf("expected 1 keyring Set call, got %d", fk.setCall)
	}
	if fk.lastSet.service != "insync-alt" || fk.lastSet.user != "master-key" {
		t.Fatalf("unexpected keyring coordinates: service=%q user=%q", fk.lastSet.service, fk.lastSet.user)
	}
	if len(fk.lastSet.password) != 44 {
		t.Fatalf("expected 44-byte base64 master key in keyring, got %d bytes", len(fk.lastSet.password))
	}
	decodedKey, err := base64.StdEncoding.DecodeString(fk.lastSet.password)
	if err != nil || len(decodedKey) != 32 {
		t.Fatalf("expected valid base64-encoded 32-byte key, got len=%d err=%v", len(decodedKey), err)
	}

	largeToken := `{"access_token":"super-secret-access-token-` + strings.Repeat("x", 5200) + `","refresh_token":"super-secret-refresh-token"}`
	if len(largeToken) <= 5000 {
		t.Fatalf("expected token > 5000 bytes, got %d", len(largeToken))
	}
	orig := Credentials{
		TokenJSON:         largeToken,
		ClientID:          "client-id-123",
		ClientSecret:      "ultra-secret-client-secret",
		AuthURL:           "https://auth.example.com/authorize",
		TokenURL:          "https://auth.example.com/token",
		WebDAVURL:         "https://dav.example.com/files",
		WebDAVVendor:      "nextcloud",
		WebDAVUser:        "alice",
		WebDAVPass:        "ultra-secret-webdav-pass",
		WebDAVBearerToken: "ultra-secret-bearer-token",
		Region:            "us-west-2",
		Tenant:            "tenant-42",
		ProxyMode:         "socks5",
		ProxyAddress:      "127.0.0.1:1080",
		ProxyUsername:     "proxy-user",
		ProxyPassword:     "ultra-secret-proxy-pass",
		Extra:             map[string]string{"custom_secret": "ultra-secret-extra-val"},
	}

	if err := v.Set("acct-1", orig); err != nil {
		t.Fatalf("Set acct-1 failed: %v", err)
	}
	got, err := v.Get("acct-1")
	if err != nil {
		t.Fatalf("Get acct-1 failed: %v", err)
	}
	if got.TokenJSON != orig.TokenJSON ||
		got.ClientID != orig.ClientID ||
		got.ClientSecret != orig.ClientSecret ||
		got.AuthURL != orig.AuthURL ||
		got.TokenURL != orig.TokenURL ||
		got.WebDAVURL != orig.WebDAVURL ||
		got.WebDAVVendor != orig.WebDAVVendor ||
		got.WebDAVUser != orig.WebDAVUser ||
		got.WebDAVPass != orig.WebDAVPass ||
		got.WebDAVBearerToken != orig.WebDAVBearerToken ||
		got.Region != orig.Region ||
		got.Tenant != orig.Tenant ||
		got.ProxyMode != orig.ProxyMode ||
		got.ProxyAddress != orig.ProxyAddress ||
		got.ProxyUsername != orig.ProxyUsername ||
		got.ProxyPassword != orig.ProxyPassword ||
		got.Extra["custom_secret"] != orig.Extra["custom_secret"] {
		t.Fatalf("round-trip mismatch: got %+v", got)
	}

	// Verify overwrite works cleanly and updates disk atomically.
	updated := orig
	updated.ClientSecret = "rotated-secret-value"
	if err := v.Set("acct-1", updated); err != nil {
		t.Fatalf("overwrite Set failed: %v", err)
	}
	if err := v.Set("acct-2", Credentials{TokenJSON: `{"access_token":"second-account-secret"}`}); err != nil {
		t.Fatalf("Set acct-2 failed: %v", err)
	}

	keys, err := v.ListKeys()
	if err != nil {
		t.Fatalf("ListKeys failed: %v", err)
	}
	if !slices.Equal(keys, []string{"acct-1", "acct-2"}) {
		t.Fatalf("unexpected keys: %v", keys)
	}

	rawVault, err := os.ReadFile(vaultPath)
	if err != nil {
		t.Fatalf("ReadFile vault failed: %v", err)
	}
	for _, secret := range []string{
		"super-secret-access-token",
		"super-secret-refresh-token",
		"rotated-secret-value",
		"ultra-secret-webdav-pass",
		"ultra-secret-bearer-token",
		"ultra-secret-proxy-pass",
		"ultra-secret-extra-val",
		"second-account-secret",
	} {
		if bytes.Contains(rawVault, []byte(secret)) {
			t.Fatalf("raw vault file leaked plaintext secret %q", secret)
		}
	}

	// Verify no temp files left behind.
	entries, err := os.ReadDir(filepath.Dir(vaultPath))
	if err != nil {
		t.Fatalf("ReadDir failed: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != "credentials.enc" {
		t.Fatalf("unexpected files in vault dir: %v", entries)
	}

	// Reopen a fresh Vault on the same file using the same keyring backend.
	kpReload := newFallbackKeyProvider(dir, defaultKeyringService, defaultKeyringUser, fk, func(string) (string, bool) {
		return "", false
	})
	v2, err := OpenVault(vaultPath, kpReload)
	if err != nil {
		t.Fatalf("reopen OpenVault failed: %v", err)
	}
	got2, err := v2.Get("acct-1")
	if err != nil {
		t.Fatalf("reopen Get acct-1 failed: %v", err)
	}
	if got2.TokenJSON != updated.TokenJSON || got2.ClientSecret != "rotated-secret-value" {
		t.Fatalf("reopened value mismatch: got %+v", got2)
	}

	// Verify Delete removes entry and is idempotent when missing.
	if err := v2.Delete("acct-2"); err != nil {
		t.Fatalf("Delete acct-2 failed: %v", err)
	}
	if err := v2.Delete("acct-2"); err != nil {
		t.Fatalf("idempotent Delete missing key failed: %v", err)
	}
	if _, err := v2.Get("acct-2"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
	keys, err = v2.ListKeys()
	if err != nil {
		t.Fatalf("ListKeys after delete failed: %v", err)
	}
	if !slices.Equal(keys, []string{"acct-1"}) {
		t.Fatalf("unexpected keys after delete: %v", keys)
	}
}

func TestVault_NonceUniquenessAndTamperRejection(t *testing.T) {
	dir := t.TempDir()
	vaultPath := filepath.Join(dir, "credentials.enc")
	key1 := make([]byte, 32)
	key2 := make([]byte, 32)
	if _, err := rand.Read(key1); err != nil {
		t.Fatal(err)
	}
	if _, err := rand.Read(key2); err != nil {
		t.Fatal(err)
	}

	kp1 := NewEnvKeyProvider("TEST_KEY", func(string) (string, bool) {
		return base64.StdEncoding.EncodeToString(key1), true
	})
	kp2 := NewEnvKeyProvider("TEST_KEY", func(string) (string, bool) {
		return base64.StdEncoding.EncodeToString(key2), true
	})

	v, err := OpenVault(vaultPath, kp1)
	if err != nil {
		t.Fatalf("OpenVault failed: %v", err)
	}
	creds := Credentials{TokenJSON: `{"access_token":"same-payload"}`, ClientSecret: "same-secret"}

	if err := v.Set("acct-a", creds); err != nil {
		t.Fatalf("first Set failed: %v", err)
	}
	env1 := readEnvelope(t, vaultPath)

	if err := v.Set("acct-a", creds); err != nil {
		t.Fatalf("second Set failed: %v", err)
	}
	env2 := readEnvelope(t, vaultPath)
	if env1.Entries["acct-a"] == env2.Entries["acct-a"] {
		t.Fatalf("encrypting identical credentials twice produced identical ciphertext")
	}

	// Wrong key must fail fast on OpenVault.
	if _, err := OpenVault(vaultPath, kp2); err == nil {
		t.Fatalf("expected OpenVault with wrong key to fail")
	}

	// Flipping a byte in ciphertext must fail on OpenVault.
	rawCT, err := base64.StdEncoding.DecodeString(env2.Entries["acct-a"])
	if err != nil {
		t.Fatal(err)
	}
	rawCT[len(rawCT)-1] ^= 0xFF
	tamperedPath := filepath.Join(dir, "tampered.enc")
	writeEnvelope(t, tamperedPath, vaultEnvelope{
		Version: vaultVersion,
		Entries: map[string]string{"acct-a": base64.StdEncoding.EncodeToString(rawCT)},
	})
	if _, err := OpenVault(tamperedPath, kp1); err == nil {
		t.Fatalf("expected OpenVault on tampered ciphertext to fail")
	}

	// Copying ciphertext under a different credential key (AAD mismatch) must fail.
	aadPath := filepath.Join(dir, "aad-mismatch.enc")
	writeEnvelope(t, aadPath, vaultEnvelope{
		Version: vaultVersion,
		Entries: map[string]string{"acct-b": env2.Entries["acct-a"]},
	})
	if _, err := OpenVault(aadPath, kp1); err == nil {
		t.Fatalf("expected OpenVault on AAD-mismatched entry to fail")
	}

	// Corrupt/non-JSON vault file must fail instead of silently wiping credentials.
	corruptPath := filepath.Join(dir, "corrupt.enc")
	if err := os.WriteFile(corruptPath, []byte("{not valid json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenVault(corruptPath, kp1); err == nil {
		t.Fatalf("expected OpenVault on corrupt vault file to fail")
	}
}

func TestCredentials_RedactsSecrets(t *testing.T) {
	creds := Credentials{
		TokenJSON:         `{"access_token":"tok-secret-999"}`,
		ClientID:          "public-client-id",
		ClientSecret:      "client-secret-999",
		WebDAVPass:        "webdav-pass-999",
		WebDAVBearerToken: "bearer-token-999",
		Extra:             map[string]string{"api_key": "extra-secret-999"},
	}

	for _, formatted := range []string{fmt.Sprintf("%v", creds), fmt.Sprintf("%#v", creds)} {
		for _, secret := range []string{
			"tok-secret-999",
			"client-secret-999",
			"webdav-pass-999",
			"bearer-token-999",
			"extra-secret-999",
		} {
			if strings.Contains(formatted, secret) {
				t.Fatalf("formatted credentials leaked secret %q: %s", secret, formatted)
			}
		}
	}
}

func TestKeyProviders(t *testing.T) {
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i + 1)
	}
	b64Key := base64.StdEncoding.EncodeToString(key)
	hexKey := hex.EncodeToString(key)

	t.Run("EnvKeyProvider base64 and hex", func(t *testing.T) {
		pB64 := NewEnvKeyProvider("K", func(string) (string, bool) { return b64Key, true })
		got, err := pB64.LoadOrCreate()
		if err != nil || !bytes.Equal(got, key) {
			t.Fatalf("base64 env failed: got len=%d err=%v", len(got), err)
		}
		if pB64.Source() != "env" {
			t.Fatalf("expected source env, got %q", pB64.Source())
		}

		pHex := NewEnvKeyProvider("K", func(string) (string, bool) { return hexKey, true })
		got, err = pHex.LoadOrCreate()
		if err != nil || !bytes.Equal(got, key) {
			t.Fatalf("hex env failed: got len=%d err=%v", len(got), err)
		}
	})

	t.Run("EnvKeyProvider invalid length", func(t *testing.T) {
		pShort := NewEnvKeyProvider("K", func(string) (string, bool) {
			return base64.StdEncoding.EncodeToString([]byte("too-short")), true
		})
		if _, err := pShort.LoadOrCreate(); err == nil {
			t.Fatalf("expected error for short key")
		}
		pRaw32ASCII := NewEnvKeyProvider("K", func(string) (string, bool) {
			return "01234567890123456789012345678901", true
		})
		if _, err := pRaw32ASCII.LoadOrCreate(); err == nil {
			t.Fatalf("expected error for non-encoded 32-char string")
		}
	})

	t.Run("SystemdCredentialProvider", func(t *testing.T) {
		credDir := t.TempDir()
		credPath := filepath.Join(credDir, defaultSystemdCredentialName)
		if err := os.WriteFile(credPath, key, 0o400); err != nil {
			t.Fatal(err)
		}
		p := NewSystemdCredentialProvider(func(name string) (string, bool) {
			if name == defaultCredentialsDirEnv {
				return credDir, true
			}
			return "", false
		})
		got, err := p.LoadOrCreate()
		if err != nil || !bytes.Equal(got, key) {
			t.Fatalf("systemd raw key failed: got len=%d err=%v", len(got), err)
		}
		if p.Source() != "systemd" {
			t.Fatalf("expected source systemd, got %q", p.Source())
		}
	})

	t.Run("FileKeyProvider create reload and permissions", func(t *testing.T) {
		dir := t.TempDir()
		keyPath := filepath.Join(dir, defaultMasterKeyFile)
		p := NewFileKeyProvider(keyPath)
		k1, err := p.LoadOrCreate()
		if err != nil || len(k1) != 32 {
			t.Fatalf("create master.key failed: len=%d err=%v", len(k1), err)
		}
		if p.Source() != "file" {
			t.Fatalf("expected source file, got %q", p.Source())
		}
		k2, err := p.LoadOrCreate()
		if err != nil || !bytes.Equal(k1, k2) {
			t.Fatalf("reload master.key mismatch: err=%v", err)
		}
		if runtime.GOOS != "windows" {
			info, err := os.Stat(keyPath)
			if err != nil {
				t.Fatal(err)
			}
			if info.Mode().Perm() != 0o600 {
				t.Fatalf("expected mode 0600, got %o", info.Mode().Perm())
			}
			if err := os.Chmod(keyPath, 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := p.LoadOrCreate(); err == nil {
				t.Fatalf("expected group/world-readable master.key to be rejected on Unix")
			}
		}
	})
}

func TestDefaultMasterKeyProvider_PrecedenceAndHeadlessFallback(t *testing.T) {
	makeKey := func(fill byte) []byte {
		k := make([]byte, 32)
		for i := range k {
			k[i] = fill
		}
		return k
	}
	envKey := makeKey(0xAA)
	sysKey := makeKey(0xBB)
	ringKey := makeKey(0xCC)

	t.Run("env overrides systemd and keyring", func(t *testing.T) {
		dir := t.TempDir()
		credDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(credDir, defaultSystemdCredentialName), sysKey, 0o600); err != nil {
			t.Fatal(err)
		}
		fk := newFakeKeyring()
		fk.data[defaultKeyringService+"\x00"+defaultKeyringUser] = base64.StdEncoding.EncodeToString(ringKey)
		env := map[string]string{
			defaultEnvVar:            base64.StdEncoding.EncodeToString(envKey),
			defaultCredentialsDirEnv: credDir,
		}
		p := newFallbackKeyProvider(dir, defaultKeyringService, defaultKeyringUser, fk, func(k string) (string, bool) {
			v, ok := env[k]
			return v, ok
		})
		got, err := p.LoadOrCreate()
		if err != nil || !bytes.Equal(got, envKey) {
			t.Fatalf("expected env key, err=%v", err)
		}
		if p.Source() != "env" {
			t.Fatalf("expected source env, got %q", p.Source())
		}
		if fk.getCall != 0 || fk.setCall != 0 {
			t.Fatalf("expected keyring not to be touched, got=%d set=%d", fk.getCall, fk.setCall)
		}
	})

	t.Run("systemd overrides keyring when credential file exists", func(t *testing.T) {
		dir := t.TempDir()
		credDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(credDir, defaultSystemdCredentialName), sysKey, 0o600); err != nil {
			t.Fatal(err)
		}
		fk := newFakeKeyring()
		fk.data[defaultKeyringService+"\x00"+defaultKeyringUser] = base64.StdEncoding.EncodeToString(ringKey)
		env := map[string]string{
			defaultCredentialsDirEnv: credDir,
		}
		p := newFallbackKeyProvider(dir, defaultKeyringService, defaultKeyringUser, fk, func(k string) (string, bool) {
			v, ok := env[k]
			return v, ok
		})
		got, err := p.LoadOrCreate()
		if err != nil || !bytes.Equal(got, sysKey) {
			t.Fatalf("expected systemd key, err=%v", err)
		}
		if p.Source() != "systemd" {
			t.Fatalf("expected source systemd, got %q", p.Source())
		}
		if fk.getCall != 0 || fk.setCall != 0 {
			t.Fatalf("expected keyring not to be touched, got=%d set=%d", fk.getCall, fk.setCall)
		}
	})

	t.Run("failing keyring falls back to master.key and persists", func(t *testing.T) {
		dir := t.TempDir()
		fk := newFakeKeyring()
		fk.getErr = errors.New("dbus unavailable")
		lookup := func(string) (string, bool) { return "", false }

		p1 := newFallbackKeyProvider(dir, defaultKeyringService, defaultKeyringUser, fk, lookup)
		k1, err := p1.LoadOrCreate()
		if err != nil || len(k1) != 32 {
			t.Fatalf("expected fallback key, len=%d err=%v", len(k1), err)
		}
		if p1.Source() != "file" {
			t.Fatalf("expected source file, got %q", p1.Source())
		}

		p2 := newFallbackKeyProvider(dir, defaultKeyringService, defaultKeyringUser, fk, lookup)
		k2, err := p2.LoadOrCreate()
		if err != nil || !bytes.Equal(k1, k2) {
			t.Fatalf("expected persisted fallback key on reopen, err=%v", err)
		}
		if fk.setCall != 0 {
			t.Fatalf("expected no keyring Set calls on failure, got %d", fk.setCall)
		}
	})

	t.Run("existing master.key reused when keyring returns ErrNotFound", func(t *testing.T) {
		dir := t.TempDir()
		keyPath := filepath.Join(dir, defaultMasterKeyFile)
		diskKey := makeKey(0xDD)
		if err := os.WriteFile(keyPath, []byte(base64.StdEncoding.EncodeToString(diskKey)), 0o600); err != nil {
			t.Fatal(err)
		}

		fk := newFakeKeyring()
		p := newFallbackKeyProvider(dir, defaultKeyringService, defaultKeyringUser, fk, func(string) (string, bool) {
			return "", false
		})
		got, err := p.LoadOrCreate()
		if err != nil || !bytes.Equal(got, diskKey) {
			t.Fatalf("expected existing disk key to be reused, err=%v", err)
		}
		if p.Source() != "file" {
			t.Fatalf("expected source file, got %q", p.Source())
		}
		if fk.setCall != 0 {
			t.Fatalf("expected keyring.Set NOT to be called when master.key already exists, got %d", fk.setCall)
		}
	})
}

func readEnvelope(t *testing.T, path string) vaultEnvelope {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile %s failed: %v", path, err)
	}
	var env vaultEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatalf("Unmarshal %s failed: %v", path, err)
	}
	return env
}

func writeEnvelope(t *testing.T, path string, env vaultEnvelope) {
	t.Helper()
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("Marshal failed: %v", err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatalf("WriteFile %s failed: %v", path, err)
	}
}
