package rcloneadapter

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"insync-alt/internal/backend/credentials"
)

const (
	ProxyModeDirect = "direct"
	ProxyModeHTTP   = "http"
	ProxyModeSOCKS5 = "socks5"
)

// ErrInvalidProxy indicates that a proxy mode or address is invalid.
var ErrInvalidProxy = errors.New("rcloneadapter: invalid proxy configuration")

// ProxyConfig holds per-account outbound network proxy settings.
type ProxyConfig struct {
	Mode     string
	Address  string
	Username string
	Password string
}

// ProxyConfigFromCredentials extracts normalized-ready proxy fields from stored credentials.
func ProxyConfigFromCredentials(c credentials.Credentials) ProxyConfig {
	mode := strings.ToLower(strings.TrimSpace(c.ProxyMode))
	if mode == "" {
		mode = ProxyModeDirect
	}
	return ProxyConfig{
		Mode:     mode,
		Address:  c.ProxyAddress,
		Username: c.ProxyUsername,
		Password: c.ProxyPassword,
	}
}

// NormalizeProxyConfig validates and canonicalizes a ProxyConfig.
func NormalizeProxyConfig(p ProxyConfig) (ProxyConfig, error) {
	mode := strings.ToLower(strings.TrimSpace(p.Mode))
	if mode == "" {
		mode = ProxyModeDirect
	}

	switch mode {
	case ProxyModeDirect:
		return ProxyConfig{Mode: ProxyModeDirect}, nil
	case ProxyModeHTTP, ProxyModeSOCKS5:
		addr := strings.TrimSpace(p.Address)
		if addr == "" {
			return ProxyConfig{}, fmt.Errorf("%w: proxy address is required for %s mode", ErrInvalidProxy, mode)
		}
		if strings.Contains(addr, "://") {
			u, err := url.Parse(addr)
			if err != nil {
				return ProxyConfig{}, fmt.Errorf("%w: invalid proxy address %q", ErrInvalidProxy, p.Address)
			}
			scheme := strings.ToLower(u.Scheme)
			switch mode {
			case ProxyModeHTTP:
				if scheme != "http" {
					return ProxyConfig{}, fmt.Errorf("%w: proxy address scheme %q does not match http mode", ErrInvalidProxy, u.Scheme)
				}
			case ProxyModeSOCKS5:
				if scheme != "socks5" && scheme != "socks5h" {
					return ProxyConfig{}, fmt.Errorf("%w: proxy address scheme %q does not match socks5 mode", ErrInvalidProxy, u.Scheme)
				}
			}
			if u.User != nil {
				return ProxyConfig{}, fmt.Errorf("%w: specify proxy credentials in username/password fields instead of address", ErrInvalidProxy)
			}
			if (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
				return ProxyConfig{}, fmt.Errorf("%w: proxy address must not include path, query, or fragment", ErrInvalidProxy)
			}
			addr = u.Host
		}

		host, portStr, err := net.SplitHostPort(addr)
		if err != nil {
			return ProxyConfig{}, fmt.Errorf("%w: proxy address must be host:port", ErrInvalidProxy)
		}
		host = strings.TrimSpace(host)
		if host == "" {
			return ProxyConfig{}, fmt.Errorf("%w: proxy host must not be empty", ErrInvalidProxy)
		}
		port, err := strconv.Atoi(portStr)
		if err != nil || port < 1 || port > 65535 {
			return ProxyConfig{}, fmt.Errorf("%w: proxy port %q must be between 1 and 65535", ErrInvalidProxy, portStr)
		}

		return ProxyConfig{
			Mode:     mode,
			Address:  net.JoinHostPort(host, strconv.Itoa(port)),
			Username: strings.TrimSpace(p.Username),
			Password: p.Password,
		}, nil
	default:
		return ProxyConfig{}, fmt.Errorf("%w: unsupported proxy mode %q (expected direct, http, or socks5)", ErrInvalidProxy, p.Mode)
	}
}

// BuildProxyURL validates p and builds a proxy URL suitable for rclone's ConfigInfo.HTTPProxy
// and Go's http.ProxyURL, or returns "" for direct connections.
func BuildProxyURL(p ProxyConfig) (string, error) {
	norm, err := NormalizeProxyConfig(p)
	if err != nil {
		return "", err
	}
	if norm.Mode == ProxyModeDirect {
		return "", nil
	}
	u := &url.URL{
		Scheme: norm.Mode,
		Host:   norm.Address,
	}
	if norm.Password != "" {
		u.User = url.UserPassword(norm.Username, norm.Password)
	} else if norm.Username != "" {
		u.User = url.User(norm.Username)
	}
	return u.String(), nil
}

// NewProxyHTTPClient returns an *http.Client configured exclusively for p.
// Direct mode explicitly clears Transport.Proxy so process environment proxy variables are ignored.
func NewProxyHTTPClient(p ProxyConfig) (*http.Client, error) {
	proxyURLStr, err := BuildProxyURL(p)
	if err != nil {
		return nil, err
	}
	base, ok := http.DefaultTransport.(*http.Transport)
	var tr *http.Transport
	if ok {
		tr = base.Clone()
	} else {
		tr = &http.Transport{}
	}
	if proxyURLStr == "" {
		tr.Proxy = nil
	} else {
		u, err := url.Parse(proxyURLStr)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidProxy, err)
		}
		tr.Proxy = http.ProxyURL(u)
	}
	return &http.Client{Transport: tr}, nil
}
