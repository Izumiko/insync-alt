package credentials

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"

	"github.com/zalando/go-keyring"
)

const (
	defaultKeyringService        = "insync-alt"
	defaultKeyringUser           = "master-key"
	defaultEnvVar                = "INSYNC_ALT_MASTER_KEY"
	defaultCredentialsDirEnv     = "CREDENTIALS_DIRECTORY"
	defaultSystemdCredentialName = "insync-alt-master-key"
	defaultMasterKeyFile         = "master.key"
)

// MasterKeyProvider loads or provisions the 32-byte master key used to encrypt the vault.
type MasterKeyProvider interface {
	LoadOrCreate() ([]byte, error)
	Source() string
}

// KeyringBackend abstracts OS keyring operations for testing and dependency injection.
type KeyringBackend interface {
	Get(service, user string) (string, error)
	Set(service, user, password string) error
}

type goKeyringBackend struct{}

func (goKeyringBackend) Get(service, user string) (string, error) {
	return keyring.Get(service, user)
}

func (goKeyringBackend) Set(service, user, password string) error {
	return keyring.Set(service, user, password)
}

// KeyringProvider stores only a 44-byte base64-encoded 32-byte master key in the OS keyring.
type KeyringProvider struct {
	Service string
	User    string
	Backend KeyringBackend
}

// NewKeyringProvider returns a KeyringProvider using the default service and user names.
func NewKeyringProvider(backend KeyringBackend) *KeyringProvider {
	if backend == nil {
		backend = goKeyringBackend{}
	}
	return &KeyringProvider{
		Service: defaultKeyringService,
		User:    defaultKeyringUser,
		Backend: backend,
	}
}

// Source returns "keyring".
func (*KeyringProvider) Source() string { return "keyring" }

// LoadOrCreate loads the master key from the OS keyring or creates and stores a new one if absent.
func (p *KeyringProvider) LoadOrCreate() ([]byte, error) {
	backend := p.Backend
	if backend == nil {
		backend = goKeyringBackend{}
	}
	raw, err := backend.Get(p.Service, p.User)
	if err == nil {
		return parseEncodedMasterKey(raw)
	}
	if !errors.Is(err, keyring.ErrNotFound) {
		return nil, fmt.Errorf("credentials: keyring get (%s/%s): %w", p.Service, p.User, err)
	}

	key, err := generateMasterKey()
	if err != nil {
		return nil, err
	}
	encoded := base64.StdEncoding.EncodeToString(key)
	if err := backend.Set(p.Service, p.User, encoded); err != nil {
		return nil, fmt.Errorf("credentials: keyring set (%s/%s): %w", p.Service, p.User, err)
	}
	return key, nil
}

// EnvKeyProvider loads a base64- or hex-encoded 32-byte master key from an environment variable.
type EnvKeyProvider struct {
	EnvVar    string
	LookupEnv func(string) (string, bool)
}

// NewEnvKeyProvider creates an EnvKeyProvider for envVar using lookupEnv (or os.LookupEnv if nil).
func NewEnvKeyProvider(envVar string, lookupEnv func(string) (string, bool)) *EnvKeyProvider {
	if lookupEnv == nil {
		lookupEnv = os.LookupEnv
	}
	return &EnvKeyProvider{
		EnvVar:    envVar,
		LookupEnv: lookupEnv,
	}
}

// Source returns "env".
func (*EnvKeyProvider) Source() string { return "env" }

// LoadOrCreate reads and parses the master key from the configured environment variable.
func (p *EnvKeyProvider) LoadOrCreate() ([]byte, error) {
	lookup := p.LookupEnv
	if lookup == nil {
		lookup = os.LookupEnv
	}
	val, ok := lookup(p.EnvVar)
	if !ok || val == "" {
		return nil, fmt.Errorf("credentials: environment variable %q is not set", p.EnvVar)
	}
	key, err := parseEncodedMasterKey(val)
	if err != nil {
		return nil, fmt.Errorf("credentials: parse %s: %w", p.EnvVar, err)
	}
	return key, nil
}

// SystemdCredentialProvider loads a master key from $CREDENTIALS_DIRECTORY/insync-alt-master-key.
type SystemdCredentialProvider struct {
	Dir       string
	Name      string
	LookupEnv func(string) (string, bool)
}

// NewSystemdCredentialProvider creates a SystemdCredentialProvider reading from CREDENTIALS_DIRECTORY.
func NewSystemdCredentialProvider(lookupEnv func(string) (string, bool)) *SystemdCredentialProvider {
	if lookupEnv == nil {
		lookupEnv = os.LookupEnv
	}
	return &SystemdCredentialProvider{
		Name:      defaultSystemdCredentialName,
		LookupEnv: lookupEnv,
	}
}

// Source returns "systemd".
func (*SystemdCredentialProvider) Source() string { return "systemd" }

// LoadOrCreate reads and parses the systemd credential file.
func (p *SystemdCredentialProvider) LoadOrCreate() ([]byte, error) {
	dir := p.Dir
	if dir == "" {
		lookup := p.LookupEnv
		if lookup == nil {
			lookup = os.LookupEnv
		}
		var ok bool
		dir, ok = lookup(defaultCredentialsDirEnv)
		if !ok || dir == "" {
			return nil, fmt.Errorf("credentials: %s is not set", defaultCredentialsDirEnv)
		}
	}
	name := p.Name
	if name == "" {
		name = defaultSystemdCredentialName
	}
	path := filepath.Join(dir, name)
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("credentials: read systemd credential %q: %w", path, err)
	}
	key, err := parseMasterKey(raw)
	if err != nil {
		return nil, fmt.Errorf("credentials: parse systemd credential %q: %w", path, err)
	}
	return key, nil
}

// FileKeyProvider persists a base64-encoded 32-byte master key in a 0600 file on disk.
type FileKeyProvider struct {
	Path string
}

// NewFileKeyProvider creates a FileKeyProvider targeting path.
func NewFileKeyProvider(path string) *FileKeyProvider {
	return &FileKeyProvider{Path: path}
}

// Source returns "file".
func (*FileKeyProvider) Source() string { return "file" }

// LoadOrCreate reads an existing key file (enforcing 0600 perms on Unix) or creates one atomically.
func (p *FileKeyProvider) LoadOrCreate() ([]byte, error) {
	if p.Path == "" {
		return nil, errors.New("credentials: master key file path must not be empty")
	}

	key, err := readKeyFile(p.Path)
	if err == nil {
		return key, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	dir := filepath.Dir(p.Path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("credentials: create master key directory %q: %w", dir, err)
	}

	key, err = generateMasterKey()
	if err != nil {
		return nil, err
	}
	encoded := []byte(base64.StdEncoding.EncodeToString(key))

	f, err := os.OpenFile(p.Path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return readKeyFile(p.Path)
		}
		return nil, fmt.Errorf("credentials: create master key file %q: %w", p.Path, err)
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(p.Path)
		}
	}()

	if _, err := f.Write(encoded); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("credentials: write master key file %q: %w", p.Path, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("credentials: sync master key file %q: %w", p.Path, err)
	}
	if err := f.Close(); err != nil {
		return nil, fmt.Errorf("credentials: close master key file %q: %w", p.Path, err)
	}
	cleanup = false
	return key, nil
}

func readKeyFile(path string) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		return nil, fmt.Errorf("credentials: stat master key file %q: %w", path, err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("credentials: master key file %q has insecure permissions %04o (must not be group/world accessible)", path, info.Mode().Perm())
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("credentials: read master key file %q: %w", path, err)
	}
	key, err := parseMasterKey(raw)
	if err != nil {
		return nil, fmt.Errorf("credentials: parse master key file %q: %w", path, err)
	}
	return key, nil
}

// FallbackKeyProvider resolves the vault master key in precedence order:
// env var -> systemd LoadCredential -> OS keyring -> local 0600 master.key file.
type FallbackKeyProvider struct {
	mu           sync.Mutex
	source       string
	envVar       string
	credDirEnv   string
	credFileName string
	keyring      *KeyringProvider
	file         *FileKeyProvider
	lookupEnv    func(string) (string, bool)
}

// DefaultMasterKeyProvider returns the standard master key provider chain for dataDir.
func DefaultMasterKeyProvider(dataDir string) MasterKeyProvider {
	return newFallbackKeyProvider(
		dataDir,
		defaultKeyringService,
		defaultKeyringUser,
		goKeyringBackend{},
		os.LookupEnv,
	)
}

func newFallbackKeyProvider(
	dataDir, service, user string,
	backend KeyringBackend,
	lookupEnv func(string) (string, bool),
) *FallbackKeyProvider {
	return &FallbackKeyProvider{
		envVar:       defaultEnvVar,
		credDirEnv:   defaultCredentialsDirEnv,
		credFileName: defaultSystemdCredentialName,
		keyring: &KeyringProvider{
			Service: service,
			User:    user,
			Backend: backend,
		},
		file:      NewFileKeyProvider(filepath.Join(dataDir, defaultMasterKeyFile)),
		lookupEnv: lookupEnv,
	}
}

// Source returns the provider source chosen by the most recent successful LoadOrCreate call.
func (p *FallbackKeyProvider) Source() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.source
}

func (p *FallbackKeyProvider) setSource(source string) {
	p.mu.Lock()
	p.source = source
	p.mu.Unlock()
}

// LoadOrCreate resolves the master key following env -> systemd -> keyring -> file precedence.
// If master.key already exists on disk and the keyring lacks the entry or is unavailable,
// master.key is reused instead of minting a mismatched key in the keyring.
func (p *FallbackKeyProvider) LoadOrCreate() ([]byte, error) {
	if val, ok := p.lookupEnv(p.envVar); ok && val != "" {
		key, err := parseEncodedMasterKey(val)
		if err != nil {
			return nil, fmt.Errorf("credentials: parse %s: %w", p.envVar, err)
		}
		p.setSource("env")
		return key, nil
	}

	if credDir, ok := p.lookupEnv(p.credDirEnv); ok && credDir != "" {
		credPath := filepath.Join(credDir, p.credFileName)
		_, err := os.Stat(credPath)
		if err == nil {
			sp := &SystemdCredentialProvider{Dir: credDir, Name: p.credFileName, LookupEnv: p.lookupEnv}
			key, loadErr := sp.LoadOrCreate()
			if loadErr != nil {
				return nil, loadErr
			}
			p.setSource(sp.Source())
			return key, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("credentials: stat systemd credential %q: %w", credPath, err)
		}
	}

	_, fileStatErr := os.Stat(p.file.Path)
	if fileStatErr != nil && !errors.Is(fileStatErr, os.ErrNotExist) {
		return nil, fmt.Errorf("credentials: stat master key file %q: %w", p.file.Path, fileStatErr)
	}
	fileExists := fileStatErr == nil

	raw, err := p.keyring.Backend.Get(p.keyring.Service, p.keyring.User)
	if err == nil {
		key, parseErr := parseEncodedMasterKey(raw)
		if parseErr != nil {
			return nil, fmt.Errorf("credentials: parse keyring master key: %w", parseErr)
		}
		p.setSource(p.keyring.Source())
		return key, nil
	}

	if fileExists {
		key, fileErr := p.file.LoadOrCreate()
		if fileErr != nil {
			return nil, fileErr
		}
		p.setSource(p.file.Source())
		return key, nil
	}

	if errors.Is(err, keyring.ErrNotFound) {
		key, genErr := generateMasterKey()
		if genErr != nil {
			return nil, genErr
		}
		encoded := base64.StdEncoding.EncodeToString(key)
		if setErr := p.keyring.Backend.Set(p.keyring.Service, p.keyring.User, encoded); setErr == nil {
			p.setSource(p.keyring.Source())
			return key, nil
		}
	}

	key, fileErr := p.file.LoadOrCreate()
	if fileErr != nil {
		return nil, fileErr
	}
	p.setSource(p.file.Source())
	return key, nil
}

func generateMasterKey() ([]byte, error) {
	key := make([]byte, masterKeySize)
	if _, err := io.ReadFull(rand.Reader, key); err != nil {
		return nil, fmt.Errorf("credentials: generate master key: %w", err)
	}
	return key, nil
}

func parseMasterKey(raw []byte) ([]byte, error) {
	if key, err := parseEncodedMasterKey(string(raw)); err == nil {
		return key, nil
	}
	if len(raw) == masterKeySize {
		key := make([]byte, masterKeySize)
		copy(key, raw)
		return key, nil
	}
	return nil, fmt.Errorf("credentials: invalid master key (expected 32 raw bytes, base64, or 64-char hex)")
}

func parseEncodedMasterKey(s string) ([]byte, error) {
	trimmed := strings.TrimSpace(s)
	if len(trimmed) == hex.EncodedLen(masterKeySize) {
		if key, err := hex.DecodeString(trimmed); err == nil && len(key) == masterKeySize {
			return key, nil
		}
	}
	for _, enc := range []*base64.Encoding{
		base64.StdEncoding,
		base64.RawStdEncoding,
		base64.URLEncoding,
		base64.RawURLEncoding,
	} {
		if key, err := enc.DecodeString(trimmed); err == nil && len(key) == masterKeySize {
			return key, nil
		}
	}
	return nil, fmt.Errorf("credentials: invalid encoded master key (expected base64 or 64-char hex decoding to %d bytes)", masterKeySize)
}
