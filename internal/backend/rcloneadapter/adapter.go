package rcloneadapter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"insync-alt/internal/backend"
	"insync-alt/internal/backend/credentials"
	"insync-alt/internal/pathutil"
	"insync-alt/internal/state"

	onedriveapi "github.com/rclone/rclone/backend/onedrive/api"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/fshttp"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/fs/walk"
	"github.com/rclone/rclone/lib/oauthutil"
)

const (
	defaultLowLevelRetries          = 1
	defaultChangeNotifyPollInterval = 15 * time.Second
	changeEventBufferSize           = 64
	maxRangeResumes                 = 3
)

// ManagerOptions configures a Manager that instantiates and caches rclone-backed RemoteStores.
type ManagerOptions struct {
	Credentials              credentials.CredentialStore
	LowLevelRetries          int
	ChangeNotifyPollInterval time.Duration
}

type storeCacheKey struct {
	accountID       string
	remoteDriveID   string
	remoteDriveType string
	remoteRootID    string
}

// Manager builds and caches backend.RemoteStore instances keyed by
// (account_id, remote_drive_id, remote_drive_type, remote_root_id).
type Manager struct {
	credentials         credentials.CredentialStore
	lowLevelRetries     int
	pollInterval        time.Duration
	oneDriveGraphBase   func(region string) string
	oneDriveHTTPClient  *http.Client
	gdriveBaseURL       func() string
	gdriveHTTPClient    *http.Client
	dropboxURLGenerator func(hostType, namespace, route string) string
	dropboxHTTPClient   *http.Client

	mu     sync.Mutex
	credMu sync.Mutex
	epoch  uint64
	stores map[storeCacheKey]backend.RemoteStore
}

// NewManager validates opts and returns a Manager ready to produce RemoteStores.
func NewManager(opts ManagerOptions) (*Manager, error) {
	if opts.Credentials == nil {
		return nil, errors.New("rcloneadapter: Credentials store must not be nil")
	}
	retries := opts.LowLevelRetries
	if retries <= 0 {
		retries = defaultLowLevelRetries
	}
	pollInterval := opts.ChangeNotifyPollInterval
	if pollInterval <= 0 {
		pollInterval = defaultChangeNotifyPollInterval
	}
	return &Manager{
		credentials:     opts.Credentials,
		lowLevelRetries: retries,
		pollInterval:    pollInterval,
		stores:          make(map[storeCacheKey]backend.RemoteStore),
	}, nil
}

// StoreFor returns a cached backend.RemoteStore for (account.ID, mapping.RemoteDriveID,
// mapping.RemoteDriveType, mapping.RemoteRootID), creating one from in-memory credentials when not yet cached.
func (m *Manager) StoreFor(ctx context.Context, account state.Account, mapping state.Mapping) (backend.RemoteStore, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	key := storeCacheKey{
		accountID:       account.ID,
		remoteDriveID:   mapping.RemoteDriveID,
		remoteDriveType: mapping.RemoteDriveType,
		remoteRootID:    mapping.RemoteRootID,
	}

	m.mu.Lock()
	if st, ok := m.stores[key]; ok {
		m.mu.Unlock()
		return st, nil
	}
	epoch := m.epoch
	m.mu.Unlock()

	built, err := m.buildStore(ctx, account, mapping)
	if err != nil {
		return nil, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	// Avoid re-populating cache with a store constructed before an invalidation.
	if m.epoch != epoch {
		return built, nil
	}
	if existing, ok := m.stores[key]; ok {
		return existing, nil
	}
	m.stores[key] = built
	return built, nil
}

// StoreFactory adapts Manager.StoreFor to the engine.StoreFactory signature.
func (m *Manager) StoreFactory() func(ctx context.Context, account state.Account, mapping state.Mapping) (backend.RemoteStore, error) {
	return func(ctx context.Context, account state.Account, mapping state.Mapping) (backend.RemoteStore, error) {
		return m.StoreFor(ctx, account, mapping)
	}
}

// Invalidate removes all cached stores matching (accountID, remoteDriveID), if present.
func (m *Manager) Invalidate(accountID, remoteDriveID string) {
	m.mu.Lock()
	for k := range m.stores {
		if k.accountID == accountID && k.remoteDriveID == remoteDriveID {
			delete(m.stores, k)
		}
	}
	m.epoch++
	m.mu.Unlock()
}

// InvalidateAccount removes all cached stores belonging to accountID.
func (m *Manager) InvalidateAccount(accountID string) {
	m.mu.Lock()
	for k := range m.stores {
		if k.accountID == accountID {
			delete(m.stores, k)
		}
	}
	m.epoch++
	m.mu.Unlock()
}

func (m *Manager) buildStore(ctx context.Context, account state.Account, mapping state.Mapping) (backend.RemoteStore, error) {
	rcloneName, err := NormalizeProvider(account.Provider)
	if err != nil {
		return nil, err
	}

	creds, err := m.credentials.Get(account.CredentialKey)
	if err != nil {
		return nil, fmt.Errorf("rcloneadapter: load credentials for account %q: %w", account.ID, err)
	}

	proxyCfg := ProxyConfigFromCredentials(creds)
	proxyURL, err := BuildProxyURL(proxyCfg)
	if err != nil {
		return nil, err
	}

	if mapping.RemoteDriveType == "shared_with_me" && mapping.RemoteRootID == "" {
		switch rcloneName {
		case "onedrive":
			return newOneDriveSharedStore(ctx, m, account, mapping, creds, proxyCfg)
		case "dropbox":
			return newDropboxSharedStore(ctx, m, account, mapping, creds, proxyCfg)
		default:
			return m.buildSharedWithMeStore(ctx, rcloneName, account, mapping, creds, proxyCfg)
		}
	}

	return m.buildRcloneStore(ctx, rcloneName, account, mapping.RemoteDriveID, mapping.RemoteDriveType, mapping.RemoteRootID, creds, proxyCfg, proxyURL, nil)
}

func (m *Manager) buildRcloneStore(
	ctx context.Context,
	rcloneName string,
	account state.Account,
	remoteDriveID string,
	remoteDriveType string,
	remoteRootID string,
	creds credentials.Credentials,
	proxyCfg ProxyConfig,
	proxyURL string,
	extraCfg map[string]string,
) (*Store, error) {
	cfgValues, err := BuildConfigValues(rcloneName, creds, remoteDriveID, remoteDriveType, remoteRootID)
	if err != nil {
		return nil, err
	}
	for k, v := range extraCfg {
		cfgValues[k] = v
	}
	if rcloneName == "onedrive" && cfgValues["drive_id"] != "" && cfgValues["root_folder_id"] != "" && !strings.Contains(cfgValues["root_folder_id"], "#") {
		cfgValues["root_folder_id"] = cfgValues["drive_id"] + "#" + cfgValues["root_folder_id"]
	}

	credKey := account.CredentialKey
	cfgMap := NewMemoryConfigMap(cfgValues, func(tokenJSON string) error {
		return m.persistTokenUpdate(credKey, tokenJSON)
	})

	fsCtx, ci := fs.AddConfig(ctx)
	ci.LowLevelRetries = m.lowLevelRetries
	ci.HTTPProxy = proxyURL

	ri, err := fs.Find(rcloneName)
	if err != nil {
		return nil, fmt.Errorf("rcloneadapter: find driver %q: %w", rcloneName, err)
	}

	fsName := sanitizeFsName(account.ID, remoteDriveID, remoteDriveType, remoteRootID)
	rcloneCfg := buildRcloneConfigMap(ri, cfgMap)
	if rcloneName == "onedrive" && (cfgValues["drive_id"] == "" || cfgValues["drive_type"] == "") {
		if err := m.discoverOneDriveDrive(fsCtx, fsName, credKey, creds, proxyCfg, remoteDriveID, cfgValues, cfgMap, rcloneCfg); err != nil {
			return nil, err
		}
	}

	// Detach the cached rclone Fs and its OAuth TokenSource from short-lived caller contexts.
	cacheCtx := context.WithoutCancel(ctx)
	cacheFsCtx, cacheCI := fs.AddConfig(cacheCtx)
	cacheCI.LowLevelRetries = m.lowLevelRetries
	cacheCI.HTTPProxy = proxyURL

	rfs, err := ri.NewFs(cacheFsCtx, fsName, "", rcloneCfg)
	if err != nil {
		return nil, mapError(err)
	}

	return &Store{
		rfs:             rfs,
		lowLevelRetries: m.lowLevelRetries,
		pollInterval:    m.pollInterval,
		proxyURL:        proxyURL,
	}, nil
}

func buildRcloneConfigMap(ri *fs.RegInfo, memMap *MemoryConfigMap) *configmap.Map {
	cfgMap := configmap.New()
	cfgMap.AddSetter(memMap)
	cfgMap.AddGetter(memMap, configmap.PriorityConfig)
	if ri != nil {
		cfgMap.AddGetter(optionsDefaultGetter{options: ri.Options}, configmap.PriorityDefault)
	}
	return cfgMap
}

func oneDriveGraphEndpoint(region string) string {
	switch strings.ToLower(strings.TrimSpace(region)) {
	case "us":
		return "https://graph.microsoft.us"
	case "de":
		return "https://graph.microsoft.de"
	case "cn":
		return "https://microsoftgraph.chinacloudapi.cn"
	default:
		return "https://graph.microsoft.com"
	}
}

func (m *Manager) oauthHTTPClient(
	ctx context.Context,
	fsName string,
	credKey string,
	rcloneName string,
	creds credentials.Credentials,
	proxyCfg ProxyConfig,
	rcloneCfg *configmap.Map,
	baseClientOverride *http.Client,
) (*http.Client, error) {
	if rcloneCfg == nil {
		cfgValues, err := BuildConfigValues(rcloneName, creds, "", "", "")
		if err != nil {
			return nil, err
		}
		memMap := NewMemoryConfigMap(cfgValues, func(tokenJSON string) error {
			return m.persistTokenUpdate(credKey, tokenJSON)
		})
		ri, err := fs.Find(rcloneName)
		if err != nil {
			return nil, fmt.Errorf("rcloneadapter: find driver %q: %w", rcloneName, err)
		}
		rcloneCfg = buildRcloneConfigMap(ri, memMap)
	}

	oauthOpts, err := resolveOAuthConfig(ctx, StartOAuthRequest{
		Provider:     rcloneName,
		ClientID:     creds.ClientID,
		ClientSecret: creds.ClientSecret,
		AuthURL:      creds.AuthURL,
		TokenURL:     creds.TokenURL,
		Region:       creds.Region,
		Tenant:       creds.Tenant,
		Proxy:        proxyCfg,
	})
	if err != nil {
		return nil, err
	}

	baseClient := baseClientOverride
	if baseClient == nil {
		if proxyCfg.Mode == ProxyModeDirect {
			var clientErr error
			baseClient, clientErr = NewProxyHTTPClient(proxyCfg)
			if clientErr != nil {
				return nil, clientErr
			}
		} else {
			proxyURL, err := BuildProxyURL(proxyCfg)
			if err != nil {
				return nil, err
			}
			fsCtx, ci := fs.AddConfig(ctx)
			ci.LowLevelRetries = m.lowLevelRetries
			ci.HTTPProxy = proxyURL
			baseClient = fshttp.NewClient(fsCtx)
		}
	}

	httpClient, _, err := oauthutil.NewClientWithBaseClient(ctx, fsName, rcloneCfg, oauthOpts.OAuth2Config, baseClient)
	if err != nil {
		return nil, mapError(fmt.Errorf("rcloneadapter: configure %s oauth client: %w", rcloneName, err))
	}
	return httpClient, nil
}

func (m *Manager) discoverOneDriveDrive(
	ctx context.Context,
	fsName string,
	credKey string,
	creds credentials.Credentials,
	proxyCfg ProxyConfig,
	mappingDriveID string,
	cfgValues map[string]string,
	memMap *MemoryConfigMap,
	rcloneCfg *configmap.Map,
) error {
	httpClient, err := m.oauthHTTPClient(ctx, fsName, credKey, "onedrive", creds, proxyCfg, rcloneCfg, m.oneDriveHTTPClient)
	if err != nil {
		return err
	}

	graphBase := oneDriveGraphEndpoint(creds.Region)
	if m.oneDriveGraphBase != nil {
		graphBase = m.oneDriveGraphBase(creds.Region)
	}
	endpointPath := "/v1.0/me/drive"
	if mappingDriveID != "" {
		endpointPath = "/v1.0/drives/" + url.PathEscape(mappingDriveID)
	}
	endpoint := strings.TrimRight(graphBase, "/") + endpointPath

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return fmt.Errorf("rcloneadapter: build onedrive drive discovery request: %w", err)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return mapError(err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return mapError(err)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return mapOneDriveDiscoveryHTTPError(resp, body)
	}

	var payload struct {
		ID        string `json:"id"`
		DriveType string `json:"driveType"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return fmt.Errorf("rcloneadapter: decode onedrive drive discovery response: %w", err)
	}

	driveID := cfgValues["drive_id"]
	if driveID == "" {
		driveID = strings.TrimSpace(payload.ID)
	}
	driveType := cfgValues["drive_type"]
	if driveType == "" {
		driveType = strings.TrimSpace(payload.DriveType)
	}
	if driveID == "" || driveType == "" {
		return errors.New("rcloneadapter: onedrive drive discovery response missing id or driveType")
	}

	memMap.Set("drive_id", driveID)
	memMap.Set("drive_type", driveType)
	if mappingDriveID == "" {
		return m.persistOneDriveDriveInfo(credKey, driveID, driveType)
	}
	return nil
}

func mapOneDriveDiscoveryHTTPError(resp *http.Response, body []byte) error {
	var odErr onedriveapi.Error
	_ = json.Unmarshal(body, &odErr)
	if resp.StatusCode == http.StatusTooManyRequests {
		return &backend.ErrRateLimit{
			RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()),
			Err:        &odErr,
		}
	}
	if odErr.ErrorInfo.Code != "" {
		if mapped := mapError(&odErr); mapped != &odErr {
			return mapped
		}
	}
	switch resp.StatusCode {
	case http.StatusUnauthorized:
		return fmt.Errorf("%w: onedrive drive discovery returned %s", backend.ErrAuthRequired, resp.Status)
	case http.StatusForbidden:
		return fmt.Errorf("%w: onedrive drive discovery returned %s", backend.ErrPermissionDenied, resp.Status)
	case http.StatusNotFound:
		return fmt.Errorf("%w: onedrive drive discovery returned %s", backend.ErrNotFound, resp.Status)
	default:
		if isTransientHTTPStatus(resp.StatusCode) {
			return fmt.Errorf("%w: onedrive drive discovery returned %s", backend.ErrTransient, resp.Status)
		}
		if odErr.ErrorInfo.Code == "" {
			odErr.ErrorInfo.Code = resp.Status
		}
		return fmt.Errorf("rcloneadapter: onedrive drive discovery failed: %w", &odErr)
	}
}

func (m *Manager) persistOneDriveDriveInfo(credKey, driveID, driveType string) error {
	m.credMu.Lock()
	defer m.credMu.Unlock()
	latest, err := m.credentials.Get(credKey)
	if err != nil {
		return err
	}
	changed := false
	if latest.DriveID == "" && driveID != "" {
		latest.DriveID = driveID
		changed = true
	}
	if latest.DriveType == "" && driveType != "" {
		latest.DriveType = driveType
		changed = true
	}
	if !changed {
		return nil
	}
	return m.credentials.Set(credKey, latest)
}

func (m *Manager) persistTokenUpdate(credKey, tokenJSON string) error {
	m.credMu.Lock()
	defer m.credMu.Unlock()
	latest, err := m.credentials.Get(credKey)
	if err != nil {
		return err
	}
	latest.TokenJSON = tokenJSON
	return m.credentials.Set(credKey, latest)
}

func sanitizeFsName(parts ...string) string {
	var nonEmpty []string
	for _, p := range parts {
		if p != "" {
			nonEmpty = append(nonEmpty, p)
		}
	}
	raw := strings.Join(nonEmpty, "_")
	cleaned := strings.Map(func(r rune) rune {
		switch r {
		case ':', '/', '\\', ' ', '\t', '\r', '\n':
			return '_'
		default:
			return r
		}
	}, raw)
	if cleaned == "" {
		return "remote"
	}
	return cleaned
}

// Store implements backend.RemoteStore on top of an rclone fs.Fs instance.
type Store struct {
	rfs             fs.Fs
	lowLevelRetries int
	pollInterval    time.Duration
	proxyURL        string
}

func (s *Store) opCtx(ctx context.Context) context.Context {
	if s.lowLevelRetries <= 0 && s.proxyURL == "" {
		return ctx
	}
	opCtx, ci := fs.AddConfig(ctx)
	if s.lowLevelRetries > 0 {
		ci.LowLevelRetries = s.lowLevelRetries
	}
	ci.HTTPProxy = s.proxyURL
	return opCtx
}

var (
	_ backend.RemoteStore      = (*Store)(nil)
	_ backend.DirLister        = (*Store)(nil)
	_ backend.DirModTimeSetter = (*Store)(nil)
)

// Capabilities reports the optional features and semantics exposed by the underlying rclone Fs.
func (s *Store) Capabilities() backend.Capabilities {
	feats := s.rfs.Features()
	return backend.Capabilities{
		SupportsChangeNotify: feats.ChangeNotify != nil,
		SupportsServerMove:   feats.Move != nil,
		SupportsHash:         s.rfs.Hashes().Contains(hash.SHA256),
		CaseSensitive:        !feats.CaseInsensitive,
	}
}

// ListDir lists a single directory level at remoteRelRoot without descending into subdirectories.
func (s *Store) ListDir(ctx context.Context, remoteRelRoot string) ([]backend.RemoteEntry, error) {
	ctx = s.opCtx(ctx)
	root, err := normalizeRemoteRoot(remoteRelRoot)
	if err != nil {
		return nil, err
	}

	entries, err := s.rfs.List(ctx, root)
	if err != nil {
		return nil, mapError(err)
	}

	out := make([]backend.RemoteEntry, 0, len(entries))
	for _, entry := range entries {
		re, _, ok, err := s.dirEntryToRemoteEntry(ctx, entry)
		if err != nil {
			return nil, err
		}
		if ok {
			out = append(out, re)
		}
	}

	slices.SortFunc(out, func(a, b backend.RemoteEntry) int {
		return strings.Compare(a.RelPath, b.RelPath)
	})
	return out, nil
}

// List recursively traverses remoteRelRoot using rclone's walk.ListR (native ListR when supported,
// concurrent directory walk otherwise) and returns sorted, deduplicated normalized entries.
func (s *Store) List(ctx context.Context, remoteRelRoot string) ([]backend.RemoteEntry, error) {
	ctx = s.opCtx(ctx)
	root, err := normalizeRemoteRoot(remoteRelRoot)
	if err != nil {
		return nil, err
	}

	var out []backend.RemoteEntry
	seen := make(map[string]struct{})
	err = walk.ListR(ctx, s.rfs, root, true, -1, walk.ListAll, func(entries fs.DirEntries) error {
		for _, entry := range entries {
			re, _, ok, err := s.dirEntryToRemoteEntry(ctx, entry)
			if err != nil {
				return err
			}
			if !ok || re.RelPath == "" || (root != "" && re.RelPath == root) {
				continue
			}
			if _, dup := seen[re.RelPath]; dup {
				continue
			}
			seen[re.RelPath] = struct{}{}
			out = append(out, re)
		}
		return nil
	})
	if err != nil {
		return nil, mapError(err)
	}

	slices.SortFunc(out, func(a, b backend.RemoteEntry) int {
		return strings.Compare(a.RelPath, b.RelPath)
	})
	return out, nil
}

// SetDirModTime updates the modification time on an existing remote directory when supported.
func (s *Store) SetDirModTime(ctx context.Context, remoteRelPath string, modTime time.Time) error {
	if modTime.IsZero() {
		return nil
	}
	feats := s.rfs.Features()
	if feats == nil || feats.DirSetModTime == nil {
		return nil
	}
	ctx = s.opCtx(ctx)
	rel, err := normalizeRemoteRoot(remoteRelPath)
	if err != nil {
		return err
	}
	if err := feats.DirSetModTime(ctx, rel, modTime.UTC()); err != nil {
		if errors.Is(err, fs.ErrorNotImplemented) {
			return nil
		}
		return mapError(err)
	}
	return nil
}

func (s *Store) dirEntryToRemoteEntry(ctx context.Context, entry fs.DirEntry) (backend.RemoteEntry, string, bool, error) {
	switch e := entry.(type) {
	case fs.Directory:
		re, err := s.dirToRemoteEntry(ctx, e)
		if err != nil {
			return backend.RemoteEntry{}, "", false, err
		}
		return re, e.Remote(), true, nil
	case fs.Object:
		re, err := s.objectToRemoteEntry(ctx, e)
		if err != nil {
			return backend.RemoteEntry{}, "", false, err
		}
		return re, "", true, nil
	default:
		return backend.RemoteEntry{}, "", false, nil
	}
}

// Stat returns metadata for a file or directory at remoteRelPath, or backend.ErrNotFound.
func (s *Store) Stat(ctx context.Context, remoteRelPath string) (backend.RemoteEntry, error) {
	ctx = s.opCtx(ctx)
	if remoteRelPath == "" || remoteRelPath == "." {
		return backend.RemoteEntry{IsDir: true}, nil
	}
	rel, err := pathutil.NormalizeRelPath(remoteRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}

	obj, err := s.rfs.NewObject(ctx, rel)
	if err == nil {
		return s.objectToRemoteEntry(ctx, obj)
	}
	if errors.Is(err, fs.ErrorIsDir) {
		dir, found, pErr := s.findDirInParent(ctx, rel)
		if pErr != nil {
			return backend.RemoteEntry{}, mapError(pErr)
		}
		if found {
			return s.dirToRemoteEntry(ctx, dir)
		}
		return backend.RemoteEntry{
			RelPath: rel,
			NormKey: pathutil.NormKey(rel),
			IsDir:   true,
		}, nil
	}
	if errors.Is(err, fs.ErrorObjectNotFound) {
		dir, found, pErr := s.findDirInParent(ctx, rel)
		if pErr != nil {
			if errors.Is(pErr, fs.ErrorDirNotFound) {
				return backend.RemoteEntry{}, fmt.Errorf("%w: %q", backend.ErrNotFound, rel)
			}
			return backend.RemoteEntry{}, mapError(pErr)
		}
		if found {
			return s.dirToRemoteEntry(ctx, dir)
		}
		return backend.RemoteEntry{}, fmt.Errorf("%w: %q", backend.ErrNotFound, rel)
	}
	return backend.RemoteEntry{}, mapError(err)
}

// Upload streams r to remoteRelPath while reporting transfer progress.
func (s *Store) Upload(ctx context.Context, remoteRelPath string, r io.Reader, size int64, modTime time.Time, progress backend.ProgressFunc) (backend.RemoteEntry, error) {
	ctx = s.opCtx(ctx)
	if r == nil {
		return backend.RemoteEntry{}, errors.New("rcloneadapter: upload reader must not be nil")
	}
	rel, err := pathutil.NormalizeRelPath(remoteRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}

	pr := &progressReader{
		r:        r,
		total:    size,
		progress: progress,
	}
	info := object.NewStaticObjectInfo(rel, modTime, size, true, nil, s.rfs)
	obj, err := s.rfs.Put(ctx, pr, info)
	if err != nil {
		return backend.RemoteEntry{}, mapError(err)
	}
	if size == 0 && progress != nil {
		progress(0, 0)
	}
	return s.objectToRemoteEntry(ctx, obj)
}

// Download streams remoteRelPath into w, resuming transient mid-stream failures with HTTP Range
// requests after verifying size and modification time have not drifted.
func (s *Store) Download(ctx context.Context, remoteRelPath string, w io.Writer, progress backend.ProgressFunc) (backend.RemoteEntry, error) {
	ctx = s.opCtx(ctx)
	if w == nil {
		return backend.RemoteEntry{}, errors.New("rcloneadapter: download writer must not be nil")
	}
	rel, err := pathutil.NormalizeRelPath(remoteRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}

	obj, err := s.rfs.NewObject(ctx, rel)
	if err != nil {
		return backend.RemoteEntry{}, mapError(err)
	}

	totalSize := obj.Size()
	origModTime := obj.ModTime(ctx)
	pw := &progressWriter{
		w:        w,
		total:    totalSize,
		progress: progress,
	}

	resumes := 0
	var opts []fs.OpenOption
	for {
		rc, err := obj.Open(ctx, opts...)
		if err != nil {
			if errors.Is(err, fs.ErrorRangeIgnored) {
				return backend.RemoteEntry{}, fmt.Errorf("%w: %w", backend.ErrTransient, err)
			}
			return backend.RemoteEntry{}, mapError(err)
		}

		_, copyErr := io.Copy(pw, rc)
		closeErr := rc.Close()
		if copyErr == nil {
			if closeErr != nil {
				return backend.RemoteEntry{}, mapError(closeErr)
			}
			if totalSize >= 0 && pw.written != totalSize {
				return backend.RemoteEntry{}, fmt.Errorf("%w: short download for %q: got %d, want %d", backend.ErrTransient, rel, pw.written, totalSize)
			}
			break
		}

		if pw.writeErr != nil {
			return backend.RemoteEntry{}, copyErr
		}
		mapped := mapError(copyErr)
		if !errors.Is(mapped, backend.ErrTransient) || ctx.Err() != nil ||
			pw.written <= 0 || totalSize <= pw.written || resumes >= maxRangeResumes {
			return backend.RemoteEntry{}, mapped
		}

		freshObj, statErr := s.rfs.NewObject(ctx, rel)
		if statErr != nil {
			return backend.RemoteEntry{}, mapError(statErr)
		}
		if freshObj.Size() != totalSize || !freshObj.ModTime(ctx).Equal(origModTime) {
			return backend.RemoteEntry{}, fmt.Errorf("%w: remote object changed during download resume for %q", backend.ErrTransient, rel)
		}
		obj = freshObj
		resumes++
		opts = []fs.OpenOption{&fs.RangeOption{Start: pw.written, End: totalSize - 1}}
	}

	if totalSize == 0 && progress != nil {
		progress(0, 0)
	}
	return s.objectToRemoteEntry(ctx, obj)
}

// Move renames or moves a file or directory on the remote using server-side move features.
func (s *Store) Move(ctx context.Context, fromRelPath, toRelPath string) (backend.RemoteEntry, error) {
	ctx = s.opCtx(ctx)
	fromRel, err := pathutil.NormalizeRelPath(fromRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	toRel, err := pathutil.NormalizeRelPath(toRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}

	feats := s.rfs.Features()
	obj, err := s.rfs.NewObject(ctx, fromRel)
	if err == nil {
		if feats.Move == nil {
			return backend.RemoteEntry{}, errors.New("rcloneadapter: server-side move unsupported")
		}
		movedObj, moveErr := feats.Move(ctx, obj, toRel)
		if moveErr != nil {
			return backend.RemoteEntry{}, mapError(moveErr)
		}
		return s.objectToRemoteEntry(ctx, movedObj)
	}
	if errors.Is(err, fs.ErrorIsDir) {
		return s.moveDir(ctx, feats, fromRel, toRel)
	}
	if errors.Is(err, fs.ErrorObjectNotFound) {
		dir, found, pErr := s.findDirInParent(ctx, fromRel)
		if pErr != nil {
			if errors.Is(pErr, fs.ErrorDirNotFound) {
				return backend.RemoteEntry{}, fmt.Errorf("%w: %q", backend.ErrNotFound, fromRel)
			}
			return backend.RemoteEntry{}, mapError(pErr)
		}
		if found {
			return s.moveDir(ctx, feats, dir.Remote(), toRel)
		}
		return backend.RemoteEntry{}, fmt.Errorf("%w: %q", backend.ErrNotFound, fromRel)
	}
	return backend.RemoteEntry{}, mapError(err)
}

func (s *Store) moveDir(ctx context.Context, feats *fs.Features, fromRel, toRel string) (backend.RemoteEntry, error) {
	if feats.DirMove == nil {
		return backend.RemoteEntry{}, errors.New("rcloneadapter: server-side directory move unsupported")
	}
	if err := feats.DirMove(ctx, s.rfs, fromRel, toRel); err != nil {
		return backend.RemoteEntry{}, mapError(err)
	}
	return s.Stat(ctx, toRel)
}

// Mkdir ensures the directory at remoteRelPath exists idempotently.
func (s *Store) Mkdir(ctx context.Context, remoteRelPath string) (backend.RemoteEntry, error) {
	ctx = s.opCtx(ctx)
	rel, err := normalizeRemoteRoot(remoteRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	if err := s.rfs.Mkdir(ctx, rel); err != nil {
		return backend.RemoteEntry{}, mapError(err)
	}
	if rel == "" {
		return backend.RemoteEntry{IsDir: true}, nil
	}
	return s.Stat(ctx, rel)
}

// Delete removes a file or directory (recursively or via Purge), returning backend.ErrNotFound when missing.
func (s *Store) Delete(ctx context.Context, remoteRelPath string) error {
	ctx = s.opCtx(ctx)
	rel, err := pathutil.NormalizeRelPath(remoteRelPath)
	if err != nil {
		return err
	}

	obj, err := s.rfs.NewObject(ctx, rel)
	if err == nil {
		return mapError(obj.Remove(ctx))
	}
	if errors.Is(err, fs.ErrorIsDir) {
		return s.deleteDir(ctx, rel)
	}
	if errors.Is(err, fs.ErrorObjectNotFound) {
		dir, found, pErr := s.findDirInParent(ctx, rel)
		if pErr != nil {
			if errors.Is(pErr, fs.ErrorDirNotFound) {
				return fmt.Errorf("%w: %q", backend.ErrNotFound, rel)
			}
			return mapError(pErr)
		}
		if !found {
			return fmt.Errorf("%w: %q", backend.ErrNotFound, rel)
		}
		return s.deleteDir(ctx, dir.Remote())
	}
	return mapError(err)
}

func (s *Store) deleteDir(ctx context.Context, rel string) error {
	if feats := s.rfs.Features(); feats.Purge != nil {
		return mapError(feats.Purge(ctx, rel))
	}

	entries, err := s.rfs.List(ctx, rel)
	if err != nil {
		return mapError(err)
	}
	for _, entry := range entries {
		switch e := entry.(type) {
		case fs.Object:
			if err := e.Remove(ctx); err != nil {
				return mapError(err)
			}
		case fs.Directory:
			if err := s.deleteDir(ctx, e.Remote()); err != nil {
				return err
			}
		}
	}
	return mapError(s.rfs.Rmdir(ctx, rel))
}

// WatchChanges bridges rclone's ChangeNotify feature onto a buffered channel of normalized ChangeEvents.
func (s *Store) WatchChanges(ctx context.Context) (<-chan backend.ChangeEvent, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = s.opCtx(ctx)
	feats := s.rfs.Features()
	if feats.ChangeNotify == nil {
		return nil, errors.New("rcloneadapter: remote does not support change notifications")
	}

	events := make(chan backend.ChangeEvent, changeEventBufferSize)
	pollCh := make(chan time.Duration, 1)
	pollCh <- s.pollInterval

	var (
		mu     sync.Mutex
		closed bool
	)

	notify := func(rawPath string, entryType fs.EntryType) {
		normPath, err := pathutil.NormalizeRelPath(rawPath)
		if err != nil {
			return
		}
		ev := backend.ChangeEvent{
			RelPath: normPath,
			IsDir:   entryType == fs.EntryDirectory,
		}
		mu.Lock()
		if !closed {
			select {
			case events <- ev:
			default:
			}
		}
		mu.Unlock()
	}

	feats.ChangeNotify(ctx, notify, pollCh)

	go func() {
		<-ctx.Done()
		mu.Lock()
		if !closed {
			closed = true
			close(events)
		}
		mu.Unlock()
	}()

	return events, nil
}

func (s *Store) findDirInParent(ctx context.Context, rel string) (fs.Directory, bool, error) {
	parent := path.Dir(rel)
	if parent == "." {
		parent = ""
	}
	entries, err := s.rfs.List(ctx, parent)
	if err != nil {
		return nil, false, err
	}
	for _, entry := range entries {
		d, ok := entry.(fs.Directory)
		if !ok {
			continue
		}
		if d.Remote() == rel {
			return d, true, nil
		}
		if normDir, nErr := pathutil.NormalizeRelPath(d.Remote()); nErr == nil && normDir == rel {
			return d, true, nil
		}
	}
	return nil, false, nil
}

func (s *Store) objectToRemoteEntry(ctx context.Context, obj fs.Object) (backend.RemoteEntry, error) {
	normRel, err := pathutil.NormalizeRelPath(obj.Remote())
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	size := obj.Size()
	modTime := obj.ModTime(ctx).UTC()
	hashes := s.rfs.Hashes()

	var contentHash string
	if hashes.Contains(hash.SHA256) {
		h, hErr := obj.Hash(ctx, hash.SHA256)
		if hErr != nil && !errors.Is(hErr, hash.ErrUnsupported) {
			return backend.RemoteEntry{}, mapError(hErr)
		}
		if h != "" {
			contentHash = strings.ToLower(h)
		}
	}

	var etag string
	if ht, h := firstSupportedHash(ctx, obj, hashes, contentHash); h != "" {
		etag = fmt.Sprintf("%s:%s", ht, h)
	} else {
		etag = fmt.Sprintf("sz%d-mt%d", size, modTime.UTC().UnixNano())
	}

	var remoteID string
	if ider, ok := obj.(fs.IDer); ok {
		remoteID = ider.ID()
	}

	return backend.RemoteEntry{
		RelPath:     normRel,
		NormKey:     pathutil.NormKey(normRel),
		RemoteID:    remoteID,
		IsDir:       false,
		Size:        size,
		ModTime:     modTime,
		ContentHash: contentHash,
		ETag:        etag,
	}, nil
}

func (s *Store) dirToRemoteEntry(ctx context.Context, dir fs.Directory) (backend.RemoteEntry, error) {
	normRel, err := pathutil.NormalizeRelPath(dir.Remote())
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	return backend.RemoteEntry{
		RelPath:  normRel,
		NormKey:  pathutil.NormKey(normRel),
		RemoteID: dir.ID(),
		IsDir:    true,
		ModTime:  dir.ModTime(ctx).UTC(),
	}, nil
}

func firstSupportedHash(ctx context.Context, obj fs.Object, hashes hash.Set, knownSHA256 string) (hash.Type, string) {
	for _, ht := range hashes.Array() {
		if ht == hash.SHA256 && knownSHA256 != "" {
			return ht, knownSHA256
		}
		h, err := obj.Hash(ctx, ht)
		if err == nil && h != "" {
			return ht, h
		}
	}
	return hash.None, ""
}

func normalizeRemoteRoot(p string) (string, error) {
	if p == "" || p == "." {
		return "", nil
	}
	return pathutil.NormalizeRelPath(p)
}

type progressReader struct {
	r        io.Reader
	written  int64
	total    int64
	progress backend.ProgressFunc
}

func (pr *progressReader) Read(p []byte) (int, error) {
	n, err := pr.r.Read(p)
	if n > 0 {
		pr.written += int64(n)
		if pr.progress != nil {
			pr.progress(pr.written, pr.total)
		}
	}
	return n, err
}

type progressWriter struct {
	w        io.Writer
	written  int64
	total    int64
	progress backend.ProgressFunc
	writeErr error
}

func (pw *progressWriter) Write(p []byte) (int, error) {
	n, err := pw.w.Write(p)
	if n > 0 {
		pw.written += int64(n)
		if pw.progress != nil {
			pw.progress(pw.written, pw.total)
		}
	}
	if err != nil {
		pw.writeErr = err
	}
	return n, err
}
