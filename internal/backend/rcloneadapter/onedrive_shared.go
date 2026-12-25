package rcloneadapter

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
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
	"github.com/rclone/rclone/fs/fshttp"
)

const (
	maxFollowedSharePointSites   = 20
	maxOneDriveContentRedirects  = 10
)

func (m *Manager) oneDriveBaseURL(creds credentials.Credentials) string {
	graphBase := oneDriveGraphEndpoint(creds.Region)
	if m.oneDriveGraphBase != nil {
		graphBase = m.oneDriveGraphBase(creds.Region)
	}
	return strings.TrimRight(graphBase, "/")
}

func resolveGraphURL(baseURL, rawOrRel string) string {
	s := strings.TrimSpace(rawOrRel)
	if strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "https://") {
		return s
	}
	return strings.TrimRight(baseURL, "/") + "/" + strings.TrimLeft(s, "/")
}

func mapOneDriveHTTPStatusError(op string, resp *http.Response, body []byte) error {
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
		return fmt.Errorf("%w: %s returned %s", backend.ErrAuthRequired, op, resp.Status)
	case http.StatusForbidden:
		return fmt.Errorf("%w: %s returned %s", backend.ErrPermissionDenied, op, resp.Status)
	case http.StatusNotFound:
		return fmt.Errorf("%w: %s returned %s", backend.ErrNotFound, op, resp.Status)
	default:
		if isTransientHTTPStatus(resp.StatusCode) {
			return fmt.Errorf("%w: %s returned %s", backend.ErrTransient, op, resp.Status)
		}
		if odErr.ErrorInfo.Code == "" {
			odErr.ErrorInfo.Code = resp.Status
		}
		return fmt.Errorf("rcloneadapter: %s failed: %w", op, &odErr)
	}
}

func isOneDriveSiteOptionalSkipError(err error) bool {
	if errors.Is(err, backend.ErrPermissionDenied) || errors.Is(err, backend.ErrNotFound) {
		return true
	}
	var odErr *onedriveapi.Error
	if errors.As(err, &odErr) && odErr != nil {
		code := strings.ToLower(strings.TrimSpace(odErr.ErrorInfo.Code))
		switch code {
		case "badrequest", "invalidrequest", "notsupported", "accessdenied", "itemnotfound", "400 bad request":
			return true
		}
	}
	return false
}

func doOneDriveGETJSON(ctx context.Context, httpClient *http.Client, op, endpoint string, dst any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return fmt.Errorf("rcloneadapter: build %s request: %w", op, err)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return mapError(err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return mapError(err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return mapOneDriveHTTPStatusError(op, resp, body)
	}
	if err := json.Unmarshal(body, dst); err != nil {
		return fmt.Errorf("rcloneadapter: decode %s response: %w", op, err)
	}
	return nil
}

type graphIdentitySet struct {
	User *struct {
		DisplayName string `json:"displayName"`
		Email       string `json:"email"`
	} `json:"user"`
}

func graphIdentityOwner(sets ...*graphIdentitySet) string {
	for _, s := range sets {
		if s == nil || s.User == nil {
			continue
		}
		if name := strings.TrimSpace(s.User.DisplayName); name != "" {
			return name
		}
		if email := strings.TrimSpace(s.User.Email); email != "" {
			return email
		}
	}
	return ""
}

type graphDriveResource struct {
	ID        string            `json:"id"`
	Name      string            `json:"name"`
	DriveType string            `json:"driveType"`
	WebURL    string            `json:"webUrl"`
	Owner     *graphIdentitySet `json:"owner"`
}

type graphDrivesResponse struct {
	Value    []graphDriveResource `json:"value"`
	NextLink string               `json:"@odata.nextLink"`
}

type graphSiteResource struct {
	ID          string `json:"id"`
	DisplayName string `json:"displayName"`
	Name        string `json:"name"`
	WebURL      string `json:"webUrl"`
}

type graphSitesResponse struct {
	Value    []graphSiteResource `json:"value"`
	NextLink string              `json:"@odata.nextLink"`
}

func (m *Manager) searchOneDriveSites(
	ctx context.Context,
	account state.Account,
	creds credentials.Credentials,
	proxyCfg ProxyConfig,
	query string,
) ([]backend.RemoteSite, error) {
	httpClient, err := m.oauthHTTPClient(ctx, sanitizeFsName(account.ID, "onedrive-sites"), account.CredentialKey, "onedrive", creds, proxyCfg, nil, m.oneDriveHTTPClient)
	if err != nil {
		return nil, err
	}
	baseURL := m.oneDriveBaseURL(creds)
	endpoint := baseURL + "/v1.0/sites?search=" + url.QueryEscape(strings.TrimSpace(query))

	var sites []backend.RemoteSite
	seen := make(map[string]struct{})
	for endpoint != "" {
		var page graphSitesResponse
		if err := doOneDriveGETJSON(ctx, httpClient, "onedrive site search", endpoint, &page); err != nil {
			return nil, err
		}
		for _, s := range page.Value {
			id := strings.TrimSpace(s.ID)
			if id == "" {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			name := strings.TrimSpace(s.DisplayName)
			if name == "" {
				name = strings.TrimSpace(s.Name)
			}
			if name == "" {
				name = id
			}
			sites = append(sites, backend.RemoteSite{
				ID:     id,
				Name:   name,
				WebURL: strings.TrimSpace(s.WebURL),
			})
		}
		if page.NextLink == "" {
			break
		}
		endpoint = resolveGraphURL(baseURL, page.NextLink)
	}
	return sites, nil
}

func fetchGraphDrives(
	ctx context.Context,
	httpClient *http.Client,
	baseURL string,
	op string,
	firstEndpoint string,
	defaultDriveType string,
	forceShared bool,
) ([]backend.RemoteDrive, error) {
	var out []backend.RemoteDrive
	endpoint := firstEndpoint
	for endpoint != "" {
		var page graphDrivesResponse
		if err := doOneDriveGETJSON(ctx, httpClient, op, endpoint, &page); err != nil {
			return nil, err
		}
		for _, d := range page.Value {
			id := strings.TrimSpace(d.ID)
			if id == "" {
				continue
			}
			dt := strings.TrimSpace(d.DriveType)
			if dt == "" {
				dt = defaultDriveType
			}
			name := strings.TrimSpace(d.Name)
			if name == "" {
				name = id
			}
			isShared := forceShared || dt == "documentLibrary"
			out = append(out, backend.RemoteDrive{
				ID:        id,
				DriveType: dt,
				Name:      name,
				WebURL:    strings.TrimSpace(d.WebURL),
				Owner:     graphIdentityOwner(d.Owner),
				IsShared:  isShared,
			})
		}
		if page.NextLink == "" {
			break
		}
		endpoint = resolveGraphURL(baseURL, page.NextLink)
	}
	return out, nil
}

func (m *Manager) listOneDriveDrives(
	ctx context.Context,
	account state.Account,
	creds credentials.Credentials,
	proxyCfg ProxyConfig,
	siteID string,
) ([]backend.RemoteDrive, error) {
	httpClient, err := m.oauthHTTPClient(ctx, sanitizeFsName(account.ID, "onedrive-drives"), account.CredentialKey, "onedrive", creds, proxyCfg, nil, m.oneDriveHTTPClient)
	if err != nil {
		return nil, err
	}
	baseURL := m.oneDriveBaseURL(creds)

	if trimmedSite := strings.TrimSpace(siteID); trimmedSite != "" {
		endpoint := baseURL + "/v1.0/sites/" + url.PathEscape(trimmedSite) + "/drives"
		return fetchGraphDrives(ctx, httpClient, baseURL, "onedrive site drives", endpoint, "documentLibrary", true)
	}

	var out []backend.RemoteDrive
	indexByID := make(map[string]int)
	appendUnique := func(d backend.RemoteDrive) {
		if d.ID == "" {
			return
		}
		if idx, exists := indexByID[d.ID]; exists {
			if d.IsDefault {
				out[idx].IsDefault = true
			}
			if out[idx].Name == "" || out[idx].Name == out[idx].ID {
				out[idx].Name = d.Name
			}
			if out[idx].DriveType == "" {
				out[idx].DriveType = d.DriveType
			}
			if out[idx].WebURL == "" {
				out[idx].WebURL = d.WebURL
			}
			if out[idx].Owner == "" {
				out[idx].Owner = d.Owner
			}
			return
		}
		indexByID[d.ID] = len(out)
		out = append(out, d)
	}

	var meDrive graphDriveResource
	meErr := doOneDriveGETJSON(ctx, httpClient, "onedrive me drive", baseURL+"/v1.0/me/drive", &meDrive)
	if meErr != nil && !errors.Is(meErr, backend.ErrNotFound) {
		return nil, meErr
	}
	if meErr == nil && strings.TrimSpace(meDrive.ID) != "" {
		name := strings.TrimSpace(meDrive.Name)
		if name == "" {
			name = "OneDrive"
		}
		appendUnique(backend.RemoteDrive{
			ID:        strings.TrimSpace(meDrive.ID),
			DriveType: strings.TrimSpace(meDrive.DriveType),
			Name:      name,
			WebURL:    strings.TrimSpace(meDrive.WebURL),
			Owner:     graphIdentityOwner(meDrive.Owner),
			IsDefault: true,
		})
	}

	meDrives, meDrivesErr := fetchGraphDrives(ctx, httpClient, baseURL, "onedrive me drives", baseURL+"/v1.0/me/drives", "", false)
	if meDrivesErr != nil {
		if meErr != nil {
			return nil, meDrivesErr
		}
		if !isOneDriveSiteOptionalSkipError(meDrivesErr) {
			return nil, meDrivesErr
		}
	} else {
		for _, d := range meDrives {
			appendUnique(d)
		}
	}

	// Best-effort SharePoint discovery: skip gracefully when SharePoint is disabled/denied (403/404).
	rootDrives, rootErr := fetchGraphDrives(ctx, httpClient, baseURL, "sharepoint root drives", baseURL+"/v1.0/sites/root/drives", "documentLibrary", true)
	if rootErr != nil {
		if !isOneDriveSiteOptionalSkipError(rootErr) {
			return nil, rootErr
		}
	} else {
		for _, d := range rootDrives {
			appendUnique(d)
		}
	}

	followedIDs, followedErr := fetchFollowedSiteIDs(ctx, httpClient, baseURL, maxFollowedSharePointSites)
	if followedErr != nil {
		if !isOneDriveSiteOptionalSkipError(followedErr) {
			return nil, followedErr
		}
	} else {
		for _, fSiteID := range followedIDs {
			ep := baseURL + "/v1.0/sites/" + url.PathEscape(fSiteID) + "/drives"
			siteDrives, sErr := fetchGraphDrives(ctx, httpClient, baseURL, "sharepoint followed site drives", ep, "documentLibrary", true)
			if sErr != nil {
				if isOneDriveSiteOptionalSkipError(sErr) {
					continue
				}
				return nil, sErr
			}
			for _, d := range siteDrives {
				appendUnique(d)
			}
		}
	}

	out = append(out, backend.RemoteDrive{
		ID:        "",
		DriveType: "shared_with_me",
		Name:      "Shared with me",
		IsShared:  true,
	})
	return out, nil
}

func fetchFollowedSiteIDs(ctx context.Context, httpClient *http.Client, baseURL string, limit int) ([]string, error) {
	endpoint := baseURL + "/v1.0/me/followedSites"
	seen := make(map[string]struct{}, limit)
	var ids []string
	for endpoint != "" && len(ids) < limit {
		var page graphSitesResponse
		if err := doOneDriveGETJSON(ctx, httpClient, "onedrive followed sites", endpoint, &page); err != nil {
			return nil, err
		}
		for _, s := range page.Value {
			id := strings.TrimSpace(s.ID)
			if id == "" {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			ids = append(ids, id)
			if len(ids) >= limit {
				break
			}
		}
		if page.NextLink == "" || len(ids) >= limit {
			break
		}
		endpoint = resolveGraphURL(baseURL, page.NextLink)
	}
	return ids, nil
}

type oneDriveSharedStore struct {
	mgr              *Manager
	account          state.Account
	mapping          state.Mapping
	httpClient       *http.Client
	unauthClient     *http.Client
	baseURL          string
	defaultDriveType string

	mu          sync.Mutex
	hasTopIndex bool
	topItems    map[string]sharedTopItem
	topList     []backend.RemoteEntry
	childStores map[string]*Store
}

var (
	_ backend.RemoteStore    = (*oneDriveSharedStore)(nil)
	_ backend.DirLister      = (*oneDriveSharedStore)(nil)
	_ backend.TargetedLister = (*oneDriveSharedStore)(nil)
)

func stopHTTPRedirects(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

func newOneDriveUnauthHTTPClient(ctx context.Context, mgr *Manager, proxyCfg ProxyConfig) (*http.Client, error) {
	if mgr.oneDriveHTTPClient != nil {
		cp := *mgr.oneDriveHTTPClient
		cp.CheckRedirect = stopHTTPRedirects
		return &cp, nil
	}
	var base *http.Client
	if proxyCfg.Mode == ProxyModeDirect {
		var err error
		base, err = NewProxyHTTPClient(proxyCfg)
		if err != nil {
			return nil, err
		}
	} else {
		proxyURL, err := BuildProxyURL(proxyCfg)
		if err != nil {
			return nil, err
		}
		fsCtx, ci := fs.AddConfig(ctx)
		ci.LowLevelRetries = mgr.lowLevelRetries
		ci.HTTPProxy = proxyURL
		base = fshttp.NewClient(fsCtx)
	}
	cp := *base
	cp.CheckRedirect = stopHTTPRedirects
	return &cp, nil
}

func newOneDriveSharedStore(
	ctx context.Context,
	mgr *Manager,
	account state.Account,
	mapping state.Mapping,
	creds credentials.Credentials,
	proxyCfg ProxyConfig,
) (*oneDriveSharedStore, error) {
	fsName := sanitizeFsName(account.ID, mapping.RemoteDriveID, mapping.RemoteDriveType, mapping.RemoteRootID)
	cacheCtx := context.WithoutCancel(ctx)
	httpClient, err := mgr.oauthHTTPClient(cacheCtx, fsName, account.CredentialKey, "onedrive", creds, proxyCfg, nil, mgr.oneDriveHTTPClient)
	if err != nil {
		return nil, err
	}
	unauthClient, err := newOneDriveUnauthHTTPClient(cacheCtx, mgr, proxyCfg)
	if err != nil {
		return nil, err
	}
	defaultDT := "personal"
	switch strings.ToLower(strings.TrimSpace(creds.DriveType)) {
	case "business", "documentlibrary":
		defaultDT = "business"
	case "personal":
		defaultDT = "personal"
	default:
		if strings.TrimSpace(creds.Tenant) != "" {
			defaultDT = "business"
		}
	}
	return &oneDriveSharedStore{
		mgr:              mgr,
		account:          account,
		mapping:          mapping,
		httpClient:       httpClient,
		unauthClient:     unauthClient,
		baseURL:          mgr.oneDriveBaseURL(creds),
		defaultDriveType: defaultDT,
		topItems:         make(map[string]sharedTopItem),
		childStores:      make(map[string]*Store),
	}, nil
}

func (o *oneDriveSharedStore) Capabilities() backend.Capabilities {
	return backend.Capabilities{
		SupportsChangeNotify: false,
		SupportsServerMove:   false,
		SupportsHash:         false,
		CaseSensitive:        false,
	}
}

func (o *oneDriveSharedStore) WatchChanges(context.Context) (<-chan backend.ChangeEvent, error) {
	return nil, errors.New("rcloneadapter: remote does not support change notifications")
}

func (o *oneDriveSharedStore) ListDir(ctx context.Context, remoteRelRoot string) ([]backend.RemoteEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	root, err := normalizeRemoteRoot(remoteRelRoot)
	if err != nil {
		return nil, err
	}
	if root == "" {
		if _, err := o.refreshTopLevel(ctx); err != nil {
			return nil, err
		}
		o.mu.Lock()
		out := slices.Clone(o.topList)
		o.mu.Unlock()
		return out, nil
	}

	item, subRel, err := o.resolvePath(ctx, root, false)
	if err != nil {
		return nil, err
	}
	if !item.IsDir {
		return nil, fmt.Errorf("%w: %q is not a directory", backend.ErrNotFound, root)
	}
	child, err := o.childStoreFor(ctx, item)
	if err != nil {
		return nil, err
	}
	entries, err := child.ListDir(ctx, subRel)
	if err != nil {
		return nil, err
	}
	return prefixSharedEntries(item, entries), nil
}

func (o *oneDriveSharedStore) List(ctx context.Context, remoteRelRoot string) ([]backend.RemoteEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	root, err := normalizeRemoteRoot(remoteRelRoot)
	if err != nil {
		return nil, err
	}
	if root != "" {
		item, subRel, err := o.resolvePath(ctx, root, false)
		if err != nil {
			return nil, err
		}
		if !item.IsDir {
			return nil, fmt.Errorf("%w: %q is not a directory", backend.ErrNotFound, root)
		}
		child, err := o.childStoreFor(ctx, item)
		if err != nil {
			return nil, err
		}
		entries, err := child.List(ctx, subRel)
		if err != nil {
			return nil, err
		}
		return prefixSharedEntries(item, entries), nil
	}

	topItems, err := o.refreshTopLevel(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]backend.RemoteEntry, 0, len(topItems))
	seen := make(map[string]struct{}, len(topItems))
	for _, it := range topItems {
		k := pathutil.NormKey(it.Entry.RelPath)
		if _, dup := seen[k]; !dup {
			seen[k] = struct{}{}
			out = append(out, it.Entry)
		}
		if !it.IsDir {
			continue
		}
		child, err := o.childStoreFor(ctx, it)
		if err != nil {
			return nil, err
		}
		sub, err := child.List(ctx, "")
		if err != nil {
			return nil, err
		}
		for _, e := range prefixSharedEntries(it, sub) {
			ek := pathutil.NormKey(e.RelPath)
			if _, dup := seen[ek]; dup {
				continue
			}
			seen[ek] = struct{}{}
			out = append(out, e)
		}
	}
	slices.SortFunc(out, func(a, b backend.RemoteEntry) int {
		return strings.Compare(a.RelPath, b.RelPath)
	})
	return out, nil
}

func (o *oneDriveSharedStore) Stat(ctx context.Context, remoteRelPath string) (backend.RemoteEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if remoteRelPath == "" || remoteRelPath == "." {
		return backend.RemoteEntry{IsDir: true}, nil
	}
	rel, err := pathutil.NormalizeRelPath(remoteRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	_, subRel := splitTopSegment(rel)
	item, _, err := o.resolvePath(ctx, rel, subRel == "")
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	if subRel == "" {
		if item.IsDir {
			return item.Entry, nil
		}
		raw, err := o.getDriveItemByID(ctx, item.DriveID, item.TargetID)
		if err != nil {
			return backend.RemoteEntry{}, err
		}
		if raw.Deleted != nil || raw.isOneNote() || raw.isFolder() {
			return backend.RemoteEntry{}, fmt.Errorf("%w: %q", backend.ErrNotFound, rel)
		}
		entry := o.graphItemToEntry(raw, item.VirtualName, item.DriveID, item.DriveType, item.TargetID, false)
		if item.Entry.ReadOnly {
			entry.ReadOnly = true
		}
		if entry.Owner == "" {
			entry.Owner = item.Entry.Owner
		}
		return entry, nil
	}
	if !item.IsDir {
		return backend.RemoteEntry{}, fmt.Errorf("%w: %q", backend.ErrNotFound, rel)
	}
	child, err := o.childStoreFor(ctx, item)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	entry, err := child.Stat(ctx, subRel)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	return prefixSharedEntry(item, entry), nil
}

func (o *oneDriveSharedStore) Download(ctx context.Context, remoteRelPath string, w io.Writer, progress backend.ProgressFunc) (backend.RemoteEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if w == nil {
		return backend.RemoteEntry{}, errors.New("rcloneadapter: download writer must not be nil")
	}
	rel, err := pathutil.NormalizeRelPath(remoteRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	item, subRel, err := o.resolvePath(ctx, rel, false)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	if subRel != "" {
		if !item.IsDir {
			return backend.RemoteEntry{}, fmt.Errorf("%w: %q", backend.ErrNotFound, rel)
		}
		child, err := o.childStoreFor(ctx, item)
		if err != nil {
			return backend.RemoteEntry{}, err
		}
		entry, err := child.Download(ctx, subRel, w, progress)
		if err != nil {
			return backend.RemoteEntry{}, err
		}
		return prefixSharedEntry(item, entry), nil
	}
	if item.IsDir {
		return backend.RemoteEntry{}, fmt.Errorf("%w: %q is a directory", backend.ErrNotFound, rel)
	}

	return downloadWithRangeResume(ctx, rel, w, progress, rangeDownloadOps{
		Stat: func(ctx context.Context) (rangeDownloadMeta, error) {
			raw, err := o.getDriveItemByID(ctx, item.DriveID, item.TargetID)
			if err != nil {
				return rangeDownloadMeta{}, err
			}
			if raw.Deleted != nil || raw.isOneNote() || raw.isFolder() {
				return rangeDownloadMeta{}, fmt.Errorf("%w: %q", backend.ErrNotFound, rel)
			}
			entry := o.graphItemToEntry(raw, item.VirtualName, item.DriveID, item.DriveType, item.TargetID, false)
			if item.Entry.ReadOnly {
				entry.ReadOnly = true
			}
			if entry.Owner == "" {
				entry.Owner = item.Entry.Owner
			}
			return rangeDownloadMeta{
				Size:    entry.Size,
				ModTime: entry.ModTime,
				Entry:   entry,
			}, nil
		},
		Open: func(ctx context.Context, startOffset, totalSize int64) (io.ReadCloser, error) {
			return o.openContentStream(ctx, item.DriveID, item.TargetID, startOffset, totalSize)
		},
	})
}

func (o *oneDriveSharedStore) Upload(ctx context.Context, remoteRelPath string, r io.Reader, size int64, modTime time.Time, progress backend.ProgressFunc) (backend.RemoteEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if r == nil {
		return backend.RemoteEntry{}, errors.New("rcloneadapter: upload reader must not be nil")
	}
	rel, err := pathutil.NormalizeRelPath(remoteRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	item, subRel, err := o.resolveWritableSubpath(ctx, rel)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	child, err := o.childStoreFor(ctx, item)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	entry, err := child.Upload(ctx, subRel, r, size, modTime, progress)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	return prefixSharedEntry(item, entry), nil
}

func (o *oneDriveSharedStore) Move(ctx context.Context, fromRelPath, toRelPath string) (backend.RemoteEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	fromRel, err := pathutil.NormalizeRelPath(fromRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	toRel, err := pathutil.NormalizeRelPath(toRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	fromItem, fromSub, err := o.resolveWritableSubpath(ctx, fromRel)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	toItem, toSub, err := o.resolveWritableSubpath(ctx, toRel)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	if fromItem.DriveID != toItem.DriveID || fromItem.TargetID != toItem.TargetID {
		return backend.RemoteEntry{}, fmt.Errorf("%w: cannot move across shared roots", backend.ErrPermissionDenied)
	}
	child, err := o.childStoreFor(ctx, fromItem)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	entry, err := child.Move(ctx, fromSub, toSub)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	return prefixSharedEntry(fromItem, entry), nil
}

func (o *oneDriveSharedStore) Mkdir(ctx context.Context, remoteRelPath string) (backend.RemoteEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	rel, err := normalizeRemoteRoot(remoteRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	if rel == "" {
		return backend.RemoteEntry{}, fmt.Errorf("%w: virtual shared root is read-only", backend.ErrPermissionDenied)
	}
	item, subRel, err := o.resolveWritableSubpath(ctx, rel)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	child, err := o.childStoreFor(ctx, item)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	entry, err := child.Mkdir(ctx, subRel)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	return prefixSharedEntry(item, entry), nil
}

func (o *oneDriveSharedStore) Delete(ctx context.Context, remoteRelPath string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	rel, err := normalizeRemoteRoot(remoteRelPath)
	if err != nil {
		return err
	}
	if rel == "" {
		return fmt.Errorf("%w: virtual shared root is read-only", backend.ErrPermissionDenied)
	}
	item, subRel, err := o.resolveWritableSubpath(ctx, rel)
	if err != nil {
		return err
	}
	child, err := o.childStoreFor(ctx, item)
	if err != nil {
		return err
	}
	return child.Delete(ctx, subRel)
}

func (o *oneDriveSharedStore) resolveWritableSubpath(ctx context.Context, rel string) (sharedTopItem, string, error) {
	_, sub := splitTopSegment(rel)
	if sub == "" {
		return sharedTopItem{}, "", fmt.Errorf("%w: virtual shared root is read-only", backend.ErrPermissionDenied)
	}
	item, subRel, err := o.resolvePath(ctx, rel, false)
	if err != nil {
		if errors.Is(err, backend.ErrNotFound) {
			return sharedTopItem{}, "", fmt.Errorf("%w: virtual shared root is read-only", backend.ErrPermissionDenied)
		}
		return sharedTopItem{}, "", err
	}
	if !item.IsDir || item.Entry.ReadOnly {
		return sharedTopItem{}, "", fmt.Errorf("%w: target shared folder is read-only", backend.ErrPermissionDenied)
	}
	return item, subRel, nil
}

// ListTargets fetches only the requested include paths and their ancestor directories
// without traversing unselected shared folders.
func (o *oneDriveSharedStore) ListTargets(ctx context.Context, remoteRoot string, includePaths []string) ([]backend.RemoteEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	targets := pruneIncludePaths(includePaths, true)
	if len(targets) == 0 {
		return nil, nil
	}
	if _, err := o.refreshTopLevel(ctx); err != nil {
		return nil, err
	}
	view := &oneDriveSnapshotTargetStore{store: o}
	return listTargetsGeneric(ctx, view, remoteRoot, targets, true)
}

type oneDriveSnapshotTargetStore struct {
	store *oneDriveSharedStore
}

func (v *oneDriveSnapshotTargetStore) Capabilities() backend.Capabilities {
	return v.store.Capabilities()
}

func (v *oneDriveSnapshotTargetStore) List(ctx context.Context, remoteRelRoot string) ([]backend.RemoteEntry, error) {
	root, err := normalizeRemoteRoot(remoteRelRoot)
	if err != nil {
		return nil, err
	}
	if root == "" {
		return v.store.List(ctx, "")
	}
	item, subRel, err := v.store.lookupCachedTop(root)
	if err != nil {
		return nil, err
	}
	if !item.IsDir {
		return nil, fmt.Errorf("%w: %q is not a directory", backend.ErrNotFound, root)
	}
	child, err := v.store.childStoreFor(ctx, item)
	if err != nil {
		return nil, err
	}
	entries, err := child.List(ctx, subRel)
	if err != nil {
		return nil, err
	}
	return prefixSharedEntries(item, entries), nil
}

func (v *oneDriveSnapshotTargetStore) Stat(ctx context.Context, remoteRelPath string) (backend.RemoteEntry, error) {
	if remoteRelPath == "" || remoteRelPath == "." {
		return backend.RemoteEntry{IsDir: true}, nil
	}
	rel, err := pathutil.NormalizeRelPath(remoteRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	item, subRel, err := v.store.lookupCachedTop(rel)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	if subRel == "" {
		return item.Entry, nil
	}
	if !item.IsDir {
		return backend.RemoteEntry{}, fmt.Errorf("%w: %q", backend.ErrNotFound, rel)
	}
	child, err := v.store.childStoreFor(ctx, item)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	entry, err := child.Stat(ctx, subRel)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	return prefixSharedEntry(item, entry), nil
}

func (v *oneDriveSnapshotTargetStore) Upload(context.Context, string, io.Reader, int64, time.Time, backend.ProgressFunc) (backend.RemoteEntry, error) {
	return backend.RemoteEntry{}, backend.ErrPermissionDenied
}
func (v *oneDriveSnapshotTargetStore) Download(context.Context, string, io.Writer, backend.ProgressFunc) (backend.RemoteEntry, error) {
	return backend.RemoteEntry{}, backend.ErrPermissionDenied
}
func (v *oneDriveSnapshotTargetStore) Move(context.Context, string, string) (backend.RemoteEntry, error) {
	return backend.RemoteEntry{}, backend.ErrPermissionDenied
}
func (v *oneDriveSnapshotTargetStore) Mkdir(context.Context, string) (backend.RemoteEntry, error) {
	return backend.RemoteEntry{}, backend.ErrPermissionDenied
}
func (v *oneDriveSnapshotTargetStore) Delete(context.Context, string) error {
	return backend.ErrPermissionDenied
}
func (v *oneDriveSnapshotTargetStore) WatchChanges(context.Context) (<-chan backend.ChangeEvent, error) {
	return nil, errors.New("rcloneadapter: remote does not support change notifications")
}

type graphDriveItemRef struct {
	DriveID   string `json:"driveId"`
	DriveType string `json:"driveType"`
	ID        string `json:"id"`
}

type graphDriveFileFacet struct {
	MimeType string `json:"mimeType"`
	Hashes   struct {
		QuickXorHash string `json:"quickXorHash"`
		Sha1Hash     string `json:"sha1Hash"`
		Sha256Hash   string `json:"sha256Hash"`
		Crc32Hash    string `json:"crc32Hash"`
	} `json:"hashes"`
}

type graphDriveSharedFacet struct {
	Owner    *graphIdentitySet `json:"owner"`
	SharedBy *graphIdentitySet `json:"sharedBy"`
}

type graphDrivePermission struct {
	Roles []string `json:"roles"`
}

type graphDriveItemBody struct {
	ID                   string                `json:"id"`
	Name                 string                `json:"name"`
	Size                 int64                 `json:"size"`
	ETag                 string                `json:"eTag"`
	CTag                 string                `json:"cTag"`
	LastModifiedDateTime string                `json:"lastModifiedDateTime"`
	FileSystemInfo       *struct {
		LastModifiedDateTime string `json:"lastModifiedDateTime"`
	} `json:"fileSystemInfo"`
	ParentReference *graphDriveItemRef    `json:"parentReference"`
	Folder          *struct{}             `json:"folder"`
	File            *graphDriveFileFacet  `json:"file"`
	Package         *struct{ Type string `json:"type"` } `json:"package"`
	Deleted         *struct{}             `json:"deleted"`
	CreatedBy       *graphIdentitySet     `json:"createdBy"`
	Shared          *graphDriveSharedFacet `json:"shared"`
	Permissions     []graphDrivePermission `json:"permissions"`
}

type graphDriveItem struct {
	graphDriveItemBody
	RemoteItem *graphDriveItemBody `json:"remoteItem"`
}

type graphDriveItemsResponse struct {
	Value    []graphDriveItem `json:"value"`
	NextLink string           `json:"@odata.nextLink"`
}

func (g graphDriveItem) isOneNote() bool {
	if g.RemoteItem != nil && g.RemoteItem.Package != nil && strings.EqualFold(g.RemoteItem.Package.Type, onedriveapi.PackageTypeOneNote) {
		return true
	}
	return g.Package != nil && strings.EqualFold(g.Package.Type, onedriveapi.PackageTypeOneNote)
}

func (g graphDriveItem) isFolder() bool {
	return (g.RemoteItem != nil && g.RemoteItem.Folder != nil) || g.Folder != nil
}

func (g graphDriveItem) isFile() bool {
	return (g.RemoteItem != nil && g.RemoteItem.File != nil) || g.File != nil
}

func (o *oneDriveSharedStore) sharerDriveTypeFallback(sharerDriveID string) string {
	if strings.HasPrefix(sharerDriveID, "b!") {
		return "business"
	}
	if o.defaultDriveType != "" {
		return o.defaultDriveType
	}
	return "personal"
}

func graphPermissionsReadOnly(permsList ...[]graphDrivePermission) bool {
	var sawPerms bool
	for _, perms := range permsList {
		if len(perms) == 0 {
			continue
		}
		sawPerms = true
		for _, p := range perms {
			for _, role := range p.Roles {
				switch strings.ToLower(strings.TrimSpace(role)) {
				case "write", "owner":
					return false
				}
			}
		}
	}
	return sawPerms
}

func (o *oneDriveSharedStore) graphItemToEntry(
	raw graphDriveItem,
	relPath string,
	sharerDriveID string,
	sharerDriveType string,
	targetID string,
	isDir bool,
) backend.RemoteEntry {
	var modTimeStr string
	if raw.RemoteItem != nil {
		if raw.RemoteItem.FileSystemInfo != nil && raw.RemoteItem.FileSystemInfo.LastModifiedDateTime != "" {
			modTimeStr = raw.RemoteItem.FileSystemInfo.LastModifiedDateTime
		} else if raw.RemoteItem.LastModifiedDateTime != "" {
			modTimeStr = raw.RemoteItem.LastModifiedDateTime
		}
	}
	if modTimeStr == "" {
		if raw.FileSystemInfo != nil && raw.FileSystemInfo.LastModifiedDateTime != "" {
			modTimeStr = raw.FileSystemInfo.LastModifiedDateTime
		} else {
			modTimeStr = raw.LastModifiedDateTime
		}
	}
	var modTime time.Time
	if modTimeStr != "" {
		if parsed, err := time.Parse(time.RFC3339Nano, modTimeStr); err == nil {
			modTime = parsed.UTC()
		}
	}

	var ownerSets []*graphIdentitySet
	if raw.RemoteItem != nil {
		if raw.RemoteItem.Shared != nil {
			ownerSets = append(ownerSets, raw.RemoteItem.Shared.Owner, raw.RemoteItem.Shared.SharedBy)
		}
		ownerSets = append(ownerSets, raw.RemoteItem.CreatedBy)
	}
	if raw.Shared != nil {
		ownerSets = append(ownerSets, raw.Shared.Owner, raw.Shared.SharedBy)
	}
	ownerSets = append(ownerSets, raw.CreatedBy)

	var perms [][]graphDrivePermission
	if raw.RemoteItem != nil {
		perms = append(perms, raw.RemoteItem.Permissions)
	}
	perms = append(perms, raw.Permissions)

	entry := backend.RemoteEntry{
		RelPath:  relPath,
		NormKey:  pathutil.NormKey(relPath),
		RemoteID: targetID,
		IsDir:    isDir,
		ModTime:  modTime,
		ReadOnly: graphPermissionsReadOnly(perms...),
		Owner:    graphIdentityOwner(ownerSets...),
	}
	if isDir {
		entry.DriveID = sharerDriveID
		entry.DriveType = sharerDriveType
		entry.RootID = targetID
		return entry
	}

	var size int64
	if raw.RemoteItem != nil && (raw.RemoteItem.Size > 0 || raw.RemoteItem.File != nil) {
		size = raw.RemoteItem.Size
	} else {
		size = raw.Size
	}
	entry.Size = size

	var fileFacet *graphDriveFileFacet
	if raw.RemoteItem != nil && raw.RemoteItem.File != nil {
		fileFacet = raw.RemoteItem.File
	} else {
		fileFacet = raw.File
	}
	var rawETag string
	if raw.RemoteItem != nil && raw.RemoteItem.ETag != "" {
		rawETag = raw.RemoteItem.ETag
	} else {
		rawETag = raw.ETag
	}

	if fileFacet != nil {
		switch {
		case fileFacet.Hashes.Sha256Hash != "":
			entry.ContentHash = strings.ToLower(fileFacet.Hashes.Sha256Hash)
			entry.ETag = "sha256:" + entry.ContentHash
		case fileFacet.Hashes.QuickXorHash != "":
			if decoded, err := base64.StdEncoding.DecodeString(fileFacet.Hashes.QuickXorHash); err == nil {
				entry.ETag = "quickxor:" + hex.EncodeToString(decoded)
			} else {
				entry.ETag = "quickxor:" + fileFacet.Hashes.QuickXorHash
			}
		case fileFacet.Hashes.Sha1Hash != "":
			entry.ETag = "sha1:" + strings.ToLower(fileFacet.Hashes.Sha1Hash)
		case fileFacet.Hashes.Crc32Hash != "":
			entry.ETag = "crc32:" + strings.ToLower(fileFacet.Hashes.Crc32Hash)
		}
	}
	if entry.ETag == "" {
		if rawETag != "" {
			entry.ETag = rawETag
		} else {
			entry.ETag = fmt.Sprintf("sz%d-mt%d", entry.Size, modTime.UTC().UnixNano())
		}
	}
	return entry
}

func (o *oneDriveSharedStore) refreshTopLevel(ctx context.Context) ([]sharedTopItem, error) {
	endpoint := o.baseURL + "/v1.0/me/drive/sharedWithMe"
	var rawItems []graphDriveItem
	for endpoint != "" {
		var page graphDriveItemsResponse
		if err := doOneDriveGETJSON(ctx, o.httpClient, "onedrive sharedWithMe", endpoint, &page); err != nil {
			return nil, err
		}
		rawItems = append(rawItems, page.Value...)
		if page.NextLink == "" {
			break
		}
		endpoint = resolveGraphURL(o.baseURL, page.NextLink)
	}

	items := make([]sharedTopItem, 0, len(rawItems))
	for _, raw := range rawItems {
		if raw.Deleted != nil || (raw.RemoteItem != nil && raw.RemoteItem.Deleted != nil) {
			continue
		}
		if raw.isOneNote() {
			continue
		}
		isDir := raw.isFolder()
		if !isDir && !raw.isFile() {
			continue
		}

		displayName := strings.TrimSpace(raw.Name)
		if displayName == "" && raw.RemoteItem != nil {
			displayName = strings.TrimSpace(raw.RemoteItem.Name)
		}

		var targetID string
		if raw.RemoteItem != nil && raw.RemoteItem.ID != "" {
			targetID = strings.TrimSpace(raw.RemoteItem.ID)
		} else {
			targetID = strings.TrimSpace(raw.ID)
		}

		var sharerDriveID, sharerDriveType string
		if raw.RemoteItem != nil && raw.RemoteItem.ParentReference != nil {
			sharerDriveID = strings.TrimSpace(raw.RemoteItem.ParentReference.DriveID)
			sharerDriveType = strings.TrimSpace(raw.RemoteItem.ParentReference.DriveType)
		}
		if raw.ParentReference != nil {
			if sharerDriveID == "" {
				sharerDriveID = strings.TrimSpace(raw.ParentReference.DriveID)
			}
			if sharerDriveType == "" {
				sharerDriveType = strings.TrimSpace(raw.ParentReference.DriveType)
			}
		}
		if sharerDriveType == "" {
			sharerDriveType = o.sharerDriveTypeFallback(sharerDriveID)
		}

		entry := o.graphItemToEntry(raw, displayName, sharerDriveID, sharerDriveType, targetID, isDir)
		disambigID := targetID
		if disambigID == "" {
			disambigID = strings.TrimSpace(raw.ID)
		}
		items = append(items, sharedTopItem{
			RawName:   displayName,
			RemoteID:  disambigID,
			IsDir:     isDir,
			Entry:     entry,
			DriveID:   sharerDriveID,
			DriveType: sharerDriveType,
			TargetID:  targetID,
		})
	}

	disambiguated := disambiguateTopLevelNames(items)
	topMap := make(map[string]sharedTopItem, len(disambiguated))
	topList := make([]backend.RemoteEntry, 0, len(disambiguated))
	for _, it := range disambiguated {
		topMap[pathutil.NormKey(it.VirtualName)] = it
		topList = append(topList, it.Entry)
	}

	o.mu.Lock()
	o.hasTopIndex = true
	o.topItems = topMap
	o.topList = topList
	o.mu.Unlock()

	return disambiguated, nil
}

func (o *oneDriveSharedStore) resolvePath(ctx context.Context, normRel string, forceRefresh bool) (sharedTopItem, string, error) {
	if forceRefresh {
		if _, err := o.refreshTopLevel(ctx); err != nil {
			return sharedTopItem{}, "", err
		}
		return o.lookupCachedTop(normRel)
	}

	o.mu.Lock()
	hasIndex := o.hasTopIndex
	o.mu.Unlock()
	if !hasIndex {
		if _, err := o.refreshTopLevel(ctx); err != nil {
			return sharedTopItem{}, "", err
		}
	}

	item, subRel, err := o.lookupCachedTop(normRel)
	if err == nil {
		return item, subRel, nil
	}
	if !errors.Is(err, backend.ErrNotFound) {
		return sharedTopItem{}, "", err
	}

	if _, rErr := o.refreshTopLevel(ctx); rErr != nil {
		return sharedTopItem{}, "", rErr
	}
	return o.lookupCachedTop(normRel)
}

func (o *oneDriveSharedStore) lookupCachedTop(normRel string) (sharedTopItem, string, error) {
	topName, subRel := splitTopSegment(normRel)
	topKey := pathutil.NormKey(topName)

	o.mu.Lock()
	item, ok := o.topItems[topKey]
	o.mu.Unlock()
	if !ok {
		return sharedTopItem{}, "", fmt.Errorf("%w: %q", backend.ErrNotFound, normRel)
	}
	return item, subRel, nil
}

func (o *oneDriveSharedStore) childStoreFor(ctx context.Context, item sharedTopItem) (*Store, error) {
	cacheKey := item.DriveID + "#" + item.TargetID
	o.mu.Lock()
	if existing, ok := o.childStores[cacheKey]; ok {
		o.mu.Unlock()
		return existing, nil
	}
	o.mu.Unlock()

	creds, err := o.mgr.credentials.Get(o.account.CredentialKey)
	if err != nil {
		return nil, fmt.Errorf("rcloneadapter: load credentials for account %q: %w", o.account.ID, err)
	}
	proxyCfg := ProxyConfigFromCredentials(creds)
	proxyURL, err := BuildProxyURL(proxyCfg)
	if err != nil {
		return nil, err
	}

	built, err := o.mgr.buildRcloneStore(ctx, "onedrive", o.account, item.DriveID, item.DriveType, item.TargetID, creds, proxyCfg, proxyURL, nil)
	if err != nil {
		return nil, err
	}

	o.mu.Lock()
	defer o.mu.Unlock()
	if existing, ok := o.childStores[cacheKey]; ok {
		return existing, nil
	}
	o.childStores[cacheKey] = built
	return built, nil
}

func (o *oneDriveSharedStore) itemEndpoint(driveID, itemID string) string {
	if driveID != "" {
		return fmt.Sprintf("%s/v1.0/drives/%s/items/%s", o.baseURL, url.PathEscape(driveID), url.PathEscape(itemID))
	}
	return fmt.Sprintf("%s/v1.0/me/drive/items/%s", o.baseURL, url.PathEscape(itemID))
}

func (o *oneDriveSharedStore) getDriveItemByID(ctx context.Context, driveID, itemID string) (graphDriveItem, error) {
	var raw graphDriveItem
	if err := doOneDriveGETJSON(ctx, o.httpClient, "onedrive shared item stat", o.itemEndpoint(driveID, itemID), &raw); err != nil {
		return graphDriveItem{}, err
	}
	return raw, nil
}

func isRedirectStatus(code int) bool {
	switch code {
	case http.StatusMovedPermanently,
		http.StatusFound,
		http.StatusSeeOther,
		http.StatusTemporaryRedirect,
		http.StatusPermanentRedirect:
		return true
	default:
		return false
	}
}

func (o *oneDriveSharedStore) openContentStream(ctx context.Context, driveID, itemID string, startOffset, totalSize int64) (io.ReadCloser, error) {
	endpoint := o.itemEndpoint(driveID, itemID) + "/content"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("rcloneadapter: build onedrive download request: %w", err)
	}
	var rangeHeader string
	if startOffset > 0 {
		if totalSize > startOffset {
			rangeHeader = fmt.Sprintf("bytes=%d-%d", startOffset, totalSize-1)
		} else {
			rangeHeader = fmt.Sprintf("bytes=%d-", startOffset)
		}
		req.Header.Set("Range", rangeHeader)
	}

	authClient := *o.httpClient
	authClient.CheckRedirect = stopHTTPRedirects

	graphURL := req.URL
	client := &authClient
	usedUnauth := false

	resp, err := client.Do(req)
	if err != nil {
		return nil, mapError(err)
	}

	for redirects := 0; isRedirectStatus(resp.StatusCode); redirects++ {
		loc := strings.TrimSpace(resp.Header.Get("Location"))
		_ = resp.Body.Close()

		if redirects >= maxOneDriveContentRedirects {
			return nil, fmt.Errorf("%w: too many redirects downloading onedrive content", backend.ErrTransient)
		}
		if loc == "" {
			return nil, errors.New("rcloneadapter: onedrive download redirect missing Location header")
		}
		nextURL, parseErr := req.URL.Parse(loc)
		if parseErr != nil {
			return nil, fmt.Errorf("rcloneadapter: invalid redirect URL from onedrive download: %w", parseErr)
		}
		if !usedUnauth && (!strings.EqualFold(nextURL.Host, graphURL.Host) ||
			!strings.EqualFold(nextURL.Scheme, graphURL.Scheme) ||
			nextURL.Query().Has("tempauth")) {
			usedUnauth = true
			client = o.unauthClient
		}

		nextReq, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, nextURL.String(), nil)
		if reqErr != nil {
			return nil, fmt.Errorf("rcloneadapter: build onedrive redirected download request: %w", reqErr)
		}
		if rangeHeader != "" {
			nextReq.Header.Set("Range", rangeHeader)
		}
		resp, err = client.Do(nextReq)
		if err != nil {
			return nil, mapError(err)
		}
		req = nextReq
	}

	if startOffset > 0 && resp.StatusCode == http.StatusOK {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("%w: remote ignored Range request with status %s", backend.ErrTransient, resp.Status)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		_ = resp.Body.Close()
		return nil, mapOneDriveHTTPStatusError("onedrive shared download", resp, body)
	}
	return resp.Body, nil
}
