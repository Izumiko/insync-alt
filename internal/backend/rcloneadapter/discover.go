package rcloneadapter

import (
	"context"
	"fmt"

	"insync-alt/internal/backend"
	"insync-alt/internal/state"
)

var _ backend.DriveDiscoverer = (*Manager)(nil)

// ListDrives discovers available remote drives, team spaces, and shared spaces for account.
func (m *Manager) ListDrives(ctx context.Context, account state.Account, siteID string) ([]backend.RemoteDrive, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	rcloneName, err := NormalizeProvider(account.Provider)
	if err != nil {
		return nil, err
	}

	creds, err := m.credentials.Get(account.CredentialKey)
	if err != nil {
		return nil, fmt.Errorf("rcloneadapter: load credentials for account %q: %w", account.ID, err)
	}
	proxyCfg, err := NormalizeProxyConfig(ProxyConfigFromCredentials(creds))
	if err != nil {
		return nil, err
	}

	switch rcloneName {
	case "drive":
		return m.listGDriveDrives(ctx, account, creds, proxyCfg)
	case "onedrive":
		return m.listOneDriveDrives(ctx, account, creds, proxyCfg, siteID)
	case "dropbox":
		return m.listDropboxDrives(ctx, account, creds, proxyCfg)
	case "webdav":
		return []backend.RemoteDrive{{
			ID:        "",
			DriveType: "",
			Name:      "WebDAV",
			IsDefault: true,
		}}, nil
	default:
		return nil, fmt.Errorf("rcloneadapter: drive discovery for provider %q is not implemented", account.Provider)
	}
}

// SearchSites searches collaboration sites (such as SharePoint sites) accessible to account.
func (m *Manager) SearchSites(ctx context.Context, account state.Account, query string) ([]backend.RemoteSite, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	rcloneName, err := NormalizeProvider(account.Provider)
	if err != nil {
		return nil, err
	}
	switch rcloneName {
	case "onedrive":
		creds, err := m.credentials.Get(account.CredentialKey)
		if err != nil {
			return nil, fmt.Errorf("rcloneadapter: load credentials for account %q: %w", account.ID, err)
		}
		proxyCfg, err := NormalizeProxyConfig(ProxyConfigFromCredentials(creds))
		if err != nil {
			return nil, err
		}
		return m.searchOneDriveSites(ctx, account, creds, proxyCfg, query)
	case "drive", "dropbox", "webdav":
		return nil, fmt.Errorf("rcloneadapter: site search is not supported for provider %q", account.Provider)
	default:
		return nil, fmt.Errorf("rcloneadapter: site search for provider %q is not implemented", account.Provider)
	}
}
