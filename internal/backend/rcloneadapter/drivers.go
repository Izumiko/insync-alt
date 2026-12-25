package rcloneadapter

import (
	"errors"
	"fmt"
	"strings"

	"insync-alt/internal/backend/credentials"

	_ "github.com/rclone/rclone/backend/drive"
	_ "github.com/rclone/rclone/backend/dropbox"
	_ "github.com/rclone/rclone/backend/onedrive"
	_ "github.com/rclone/rclone/backend/webdav"
	"github.com/rclone/rclone/fs/config/obscure"
)

// NormalizeProvider maps supported user-facing provider names to canonical rclone driver names.
func NormalizeProvider(provider string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(provider)) {
	case "gdrive", "drive":
		return "drive", nil
	case "onedrive":
		return "onedrive", nil
	case "dropbox":
		return "dropbox", nil
	case "webdav":
		return "webdav", nil
	default:
		return "", fmt.Errorf("rcloneadapter: unsupported provider %q", provider)
	}
}

// BuildConfigValues builds an in-memory rclone option map for the given provider, credentials, and space identifiers.
func BuildConfigValues(rcloneName string, creds credentials.Credentials, remoteDriveID, remoteDriveType, remoteRootID string) (map[string]string, error) {
	normalized, err := NormalizeProvider(rcloneName)
	if err != nil {
		return nil, err
	}

	cfg := make(map[string]string)
	switch normalized {
	case "drive":
		setOAuthValues(cfg, creds)
		cfg["skip_gdocs"] = "true"
		setIfNonEmpty(cfg, "team_drive", remoteDriveID)
		setIfNonEmpty(cfg, "root_folder_id", remoteRootID)
	case "onedrive":
		setOAuthValues(cfg, creds)
		driveID := remoteDriveID
		if driveID == "" {
			driveID = creds.DriveID
		}
		driveType := remoteDriveType
		if driveType == "" {
			driveType = creds.DriveType
		}
		setIfNonEmpty(cfg, "drive_id", driveID)
		setIfNonEmpty(cfg, "drive_type", driveType)
		setIfNonEmpty(cfg, "root_folder_id", remoteRootID)
		setIfNonEmpty(cfg, "region", creds.Region)
		setIfNonEmpty(cfg, "tenant", creds.Tenant)
		if creds.Extra != nil {
			setIfNonEmpty(cfg, "tenant_url", creds.Extra["tenant_url"])
			setIfNonEmpty(cfg, "tenant_api_version", creds.Extra["tenant_api_version"])
		}
	case "dropbox":
		setOAuthValues(cfg, creds)
		if remoteDriveType == "dropbox_namespace" && remoteDriveID != "" {
			cfg["root_namespace"] = remoteDriveID
		}
	case "webdav":
		if strings.TrimSpace(creds.WebDAVURL) == "" {
			return nil, errors.New("rcloneadapter: webdav url is required")
		}
		cfg["url"] = creds.WebDAVURL
		vendor := creds.WebDAVVendor
		if vendor == "" {
			vendor = "other"
		}
		cfg["vendor"] = vendor
		setIfNonEmpty(cfg, "user", creds.WebDAVUser)
		if creds.WebDAVPass != "" {
			obscured, err := obscure.Obscure(creds.WebDAVPass)
			if err != nil {
				return nil, fmt.Errorf("rcloneadapter: obscure webdav password: %w", err)
			}
			cfg["pass"] = obscured
		}
		setIfNonEmpty(cfg, "bearer_token", creds.WebDAVBearerToken)
	}
	return cfg, nil
}

func setOAuthValues(cfg map[string]string, creds credentials.Credentials) {
	setIfNonEmpty(cfg, "token", creds.TokenJSON)
	setIfNonEmpty(cfg, "client_id", creds.ClientID)
	setIfNonEmpty(cfg, "client_secret", creds.ClientSecret)
	setIfNonEmpty(cfg, "auth_url", creds.AuthURL)
	setIfNonEmpty(cfg, "token_url", creds.TokenURL)
}

func setIfNonEmpty(cfg map[string]string, key, value string) {
	if value != "" {
		cfg[key] = value
	}
}
