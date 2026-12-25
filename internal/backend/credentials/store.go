package credentials

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

const (
	vaultVersion  = 1
	masterKeySize = 32
)

// ErrNotFound indicates that the requested credential key does not exist in the store.
var ErrNotFound = errors.New("credentials: not found")

// Credentials holds secret and non-secret account material stored in the encrypted vault.
type Credentials struct {
	TokenJSON         string            `json:"token_json,omitempty"`
	ClientID          string            `json:"client_id,omitempty"`
	ClientSecret      string            `json:"client_secret,omitempty"`
	AuthURL           string            `json:"auth_url,omitempty"`
	TokenURL          string            `json:"token_url,omitempty"`
	WebDAVURL         string            `json:"webdav_url,omitempty"`
	WebDAVVendor      string            `json:"webdav_vendor,omitempty"`
	WebDAVUser        string            `json:"webdav_user,omitempty"`
	WebDAVPass        string            `json:"webdav_pass,omitempty"`
	WebDAVBearerToken string            `json:"webdav_bearer_token,omitempty"`
	Region            string            `json:"region,omitempty"`
	Tenant            string            `json:"tenant,omitempty"`
	DriveID           string            `json:"drive_id,omitempty"`
	DriveType         string            `json:"drive_type,omitempty"`
	ProxyMode         string            `json:"proxy_mode,omitempty"`
	ProxyAddress      string            `json:"proxy_address,omitempty"`
	ProxyUsername     string            `json:"proxy_username,omitempty"`
	ProxyPassword     string            `json:"proxy_password,omitempty"`
	Extra             map[string]string `json:"extra,omitempty"`
}

// String returns a redacted representation of Credentials so secrets never leak to logs.
func (c Credentials) String() string {
	return c.redactedSummary("Credentials")
}

// GoString returns a redacted Go-syntax representation of Credentials.
func (c Credentials) GoString() string {
	return c.redactedSummary("credentials.Credentials")
}

func (c Credentials) redactedSummary(prefix string) string {
	return fmt.Sprintf(
		"%s{client_id:%q auth_url:%q token_url:%q webdav_url:%q webdav_vendor:%q webdav_user:%q region:%q tenant:%q drive_id:%q drive_type:%q proxy_mode:%q proxy_address:%q proxy_username:%q token_json:%s client_secret:%s webdav_pass:%s webdav_bearer_token:%s proxy_password:%s extra_keys:%d}",
		prefix,
		c.ClientID,
		c.AuthURL,
		c.TokenURL,
		c.WebDAVURL,
		c.WebDAVVendor,
		c.WebDAVUser,
		c.Region,
		c.Tenant,
		c.DriveID,
		c.DriveType,
		c.ProxyMode,
		c.ProxyAddress,
		c.ProxyUsername,
		redactedMarker(c.TokenJSON),
		redactedMarker(c.ClientSecret),
		redactedMarker(c.WebDAVPass),
		redactedMarker(c.WebDAVBearerToken),
		redactedMarker(c.ProxyPassword),
		len(c.Extra),
	)
}

func redactedMarker(v string) string {
	if v == "" {
		return "<empty>"
	}
	return "<redacted>"
}

// CredentialStore defines persistence operations for account credentials.
type CredentialStore interface {
	Get(key string) (Credentials, error)
	Set(key string, creds Credentials) error
	Delete(key string) error
	ListKeys() ([]string, error)
}

type vaultEnvelope struct {
	Version int               `json:"version"`
	Entries map[string]string `json:"entries"`
}

// Vault persists envelope-encrypted account credentials using AES-256-GCM.
type Vault struct {
	mu        sync.Mutex
	path      string
	keySource string
	aead      cipher.AEAD
	entries   map[string]string
}

var _ CredentialStore = (*Vault)(nil)

// OpenVault opens or initializes an AES-256-GCM encrypted vault at vaultPath using keyProvider.
// Existing entries are verified to decrypt cleanly so a wrong key or tampered file fails fast.
func OpenVault(vaultPath string, keyProvider MasterKeyProvider) (*Vault, error) {
	if vaultPath == "" {
		return nil, errors.New("credentials: vault path must not be empty")
	}
	if keyProvider == nil {
		return nil, errors.New("credentials: key provider must not be nil")
	}

	dir := filepath.Dir(vaultPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("credentials: create vault directory %q: %w", dir, err)
	}

	key, err := keyProvider.LoadOrCreate()
	if err != nil {
		return nil, fmt.Errorf("credentials: load master key: %w", err)
	}
	if len(key) != masterKeySize {
		return nil, fmt.Errorf("credentials: master key must be %d bytes, got %d", masterKeySize, len(key))
	}

	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("credentials: init cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("credentials: init gcm: %w", err)
	}

	v := &Vault{
		path:      vaultPath,
		keySource: keyProvider.Source(),
		aead:      aead,
		entries:   make(map[string]string),
	}

	data, err := os.ReadFile(vaultPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return v, nil
		}
		return nil, fmt.Errorf("credentials: read vault %q: %w", vaultPath, err)
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, fmt.Errorf("credentials: vault file %q is empty or corrupt", vaultPath)
	}

	var env vaultEnvelope
	if err := json.Unmarshal(data, &env); err != nil {
		return nil, fmt.Errorf("credentials: parse vault %q: %w", vaultPath, err)
	}
	if env.Version != vaultVersion {
		return nil, fmt.Errorf("credentials: unsupported vault version %d (expected %d)", env.Version, vaultVersion)
	}
	if env.Entries != nil {
		v.entries = env.Entries
	}

	keys := make([]string, 0, len(v.entries))
	for k := range v.entries {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if _, err := v.decryptLocked(k, v.entries[k]); err != nil {
			return nil, fmt.Errorf("credentials: verify entry %q: %w", k, err)
		}
	}

	return v, nil
}

// KeySource returns the identifier of the provider that supplied the vault master key.
func (v *Vault) KeySource() string {
	return v.keySource
}

// Get decrypts and returns the credentials stored under key, or ErrNotFound if absent.
func (v *Vault) Get(key string) (Credentials, error) {
	if key == "" {
		return Credentials{}, errors.New("credentials: key must not be empty")
	}

	v.mu.Lock()
	defer v.mu.Unlock()

	encoded, ok := v.entries[key]
	if !ok {
		return Credentials{}, ErrNotFound
	}
	plaintext, err := v.decryptLocked(key, encoded)
	if err != nil {
		return Credentials{}, err
	}

	var creds Credentials
	if err := json.Unmarshal(plaintext, &creds); err != nil {
		return Credentials{}, fmt.Errorf("credentials: decode entry %q: %w", key, err)
	}
	return creds, nil
}

// Set encrypts creds under key with a fresh random nonce and atomically persists the vault.
func (v *Vault) Set(key string, creds Credentials) error {
	if key == "" {
		return errors.New("credentials: key must not be empty")
	}

	plaintext, err := json.Marshal(creds)
	if err != nil {
		return fmt.Errorf("credentials: encode entry %q: %w", key, err)
	}

	v.mu.Lock()
	defer v.mu.Unlock()

	encoded, err := v.encryptLocked(key, plaintext)
	if err != nil {
		return err
	}

	prev, existed := v.entries[key]
	v.entries[key] = encoded
	if err := v.persistLocked(); err != nil {
		if existed {
			v.entries[key] = prev
		} else {
			delete(v.entries, key)
		}
		return err
	}
	return nil
}

// Delete removes key from the vault and persists atomically. Missing keys are a no-op.
func (v *Vault) Delete(key string) error {
	if key == "" {
		return errors.New("credentials: key must not be empty")
	}

	v.mu.Lock()
	defer v.mu.Unlock()

	prev, existed := v.entries[key]
	if !existed {
		return nil
	}

	delete(v.entries, key)
	if err := v.persistLocked(); err != nil {
		v.entries[key] = prev
		return err
	}
	return nil
}

// ListKeys returns all credential keys currently stored in the vault in sorted order.
func (v *Vault) ListKeys() ([]string, error) {
	v.mu.Lock()
	defer v.mu.Unlock()

	keys := make([]string, 0, len(v.entries))
	for k := range v.entries {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys, nil
}

func (v *Vault) encryptLocked(key string, plaintext []byte) (string, error) {
	nonce := make([]byte, v.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", fmt.Errorf("credentials: generate nonce: %w", err)
	}
	sealed := v.aead.Seal(nonce, nonce, plaintext, []byte(key))
	return base64.StdEncoding.EncodeToString(sealed), nil
}

func (v *Vault) decryptLocked(key, encoded string) ([]byte, error) {
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("credentials: base64 decode entry %q: %w", key, err)
	}
	nonceSize := v.aead.NonceSize()
	if len(raw) < nonceSize {
		return nil, fmt.Errorf("credentials: entry %q ciphertext too short", key)
	}
	nonce, ciphertext := raw[:nonceSize], raw[nonceSize:]
	plaintext, err := v.aead.Open(nil, nonce, ciphertext, []byte(key))
	if err != nil {
		return nil, fmt.Errorf("credentials: decrypt entry %q: %w", key, err)
	}
	return plaintext, nil
}

func (v *Vault) persistLocked() error {
	env := vaultEnvelope{
		Version: vaultVersion,
		Entries: v.entries,
	}
	payload, err := json.MarshalIndent(env, "", "  ")
	if err != nil {
		return fmt.Errorf("credentials: marshal vault: %w", err)
	}

	var suffix [8]byte
	if _, err := io.ReadFull(rand.Reader, suffix[:]); err != nil {
		return fmt.Errorf("credentials: generate temp filename suffix: %w", err)
	}

	dir := filepath.Dir(v.path)
	tmpPath := filepath.Join(dir, filepath.Base(v.path)+".tmp."+hex.EncodeToString(suffix[:]))

	f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("credentials: create temp vault %q: %w", tmpPath, err)
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := f.Write(payload); err != nil {
		_ = f.Close()
		return fmt.Errorf("credentials: write temp vault %q: %w", tmpPath, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("credentials: sync temp vault %q: %w", tmpPath, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("credentials: close temp vault %q: %w", tmpPath, err)
	}
	if err := os.Rename(tmpPath, v.path); err != nil {
		return fmt.Errorf("credentials: replace vault %q: %w", v.path, err)
	}
	cleanup = false
	return nil
}
