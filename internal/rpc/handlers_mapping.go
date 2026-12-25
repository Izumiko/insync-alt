package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"insync-alt/internal/backend"
	"insync-alt/internal/ignore"
	"insync-alt/internal/pathutil"
	"insync-alt/internal/state"
	"insync-alt/pkg/ipc"
)

type mappingListParams struct {
	AccountID string `json:"account_id,omitempty"`
}

func (s *Server) buildMappingInfo(ctx context.Context, m state.Mapping, extraSecrets ...string) ipc.MappingInfo {
	status := s.coord.MappingState(m.ID)
	if status == "" {
		status = m.Status
	}
	info := ipc.MappingInfo{
		ID:                  m.ID,
		AccountID:           m.AccountID,
		RemoteDriveID:       m.RemoteDriveID,
		RemoteDriveType:     m.RemoteDriveType,
		RemoteRootID:        m.RemoteRootID,
		LocalRoot:           m.LocalRoot,
		RemoteRoot:          m.RemoteRoot,
		Mode:                m.Mode,
		BackupDeleteRemote:  m.BackupDeleteRemote,
		DownloadDeleteLocal: m.DownloadDeleteLocal,
		SelectiveDefault:    m.SelectiveDefault,
		ConflictPolicy:      m.ConflictPolicy,
		PollIntervalSec:     m.PollIntervalSec,
		Paused:              m.Paused,
		Status:              status,
		CreatedAt:           m.CreatedAt,
		UpdatedAt:           m.UpdatedAt,
	}
	if mss, err := s.store.GetMappingSyncState(ctx, m.ID); err == nil {
		info.LastError = redactMessage(mss.LastError, extraSecrets...)
		info.ConsecutiveFailures = mss.ConsecutiveFailures
		if !mss.LastSuccessAt.IsZero() {
			t := mss.LastSuccessAt
			info.LastSuccessAt = &t
		}
	}
	return info
}

func (s *Server) handleMappingList(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params mappingListParams
	if err := decodeParams(rawParams, &params, true); err != nil {
		return nil, nil, err
	}
	mappings, err := s.store.ListMappings(ctx)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	filterAcct := strings.TrimSpace(params.AccountID)
	allSecrets := s.allAccountSecrets(ctx)
	out := make([]ipc.MappingInfo, 0, len(mappings))
	for _, m := range mappings {
		if filterAcct != "" && m.AccountID != filterAcct {
			continue
		}
		out = append(out, s.buildMappingInfo(ctx, m, allSecrets...))
	}
	return ipc.MappingListResult{Mappings: out}, nil, nil
}

func (s *Server) handleMappingCreate(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params ipc.MappingCreateParams
	if err := decodeParams(rawParams, &params, false); err != nil {
		return nil, nil, err
	}
	accountID := strings.TrimSpace(params.AccountID)
	if accountID == "" {
		return nil, nil, rpcError(ipc.CodeInvalidParams, "account_id is required")
	}
	if _, err := s.store.GetAccount(ctx, accountID); err != nil {
		return nil, nil, toRPCError(err)
	}

	localRoot, err := validateLocalRootDir(params.LocalRoot)
	if err != nil {
		return nil, nil, rpcError(ipc.CodeInvalidParams, err.Error())
	}
	remoteRoot, err := normalizeRemotePath(params.RemoteRoot)
	if err != nil {
		return nil, nil, rpcError(ipc.CodeInvalidParams, err.Error())
	}
	if params.PollIntervalSec < 0 {
		return nil, nil, rpcError(ipc.CodeInvalidParams, "poll_interval_sec must be >= 0")
	}

	status := state.StatusIdle
	if params.Paused {
		status = "paused"
	}
	mappingID := strings.TrimSpace(params.ID)
	initialRules := toStateSelectiveRules(mappingID, params.InitialSelectiveRules)
	created, err := s.store.CreateMappingWithRules(ctx, state.Mapping{
		ID:                  mappingID,
		AccountID:           accountID,
		RemoteDriveID:       strings.TrimSpace(params.RemoteDriveID),
		RemoteDriveType:     strings.TrimSpace(params.RemoteDriveType),
		RemoteRootID:        strings.TrimSpace(params.RemoteRootID),
		LocalRoot:           localRoot,
		RemoteRoot:          remoteRoot,
		Mode:                strings.TrimSpace(params.Mode),
		BackupDeleteRemote:  params.BackupDeleteRemote,
		DownloadDeleteLocal: params.DownloadDeleteLocal,
		SelectiveDefault:    strings.TrimSpace(params.SelectiveDefault),
		ConflictPolicy:      strings.TrimSpace(params.ConflictPolicy),
		PollIntervalSec:     params.PollIntervalSec,
		Paused:              params.Paused,
		Status:              status,
	}, initialRules)
	if err != nil {
		return nil, nil, toRPCError(err)
	}

	secrets := s.accountSecrets(ctx, accountID)
	if err := s.coord.AddMapping(ctx, created.ID); err != nil {
		_ = s.store.DeleteMapping(s.ctx, created.ID)
		return nil, nil, toRPCError(err, secrets...)
	}
	if !created.Paused {
		if err := s.store.SetSetting(ctx, "global_paused", "false"); err != nil {
			return nil, nil, toRPCError(err)
		}
	}
	return s.buildMappingInfo(ctx, created, secrets...), nil, nil
}

func (s *Server) handleMappingUpdate(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params ipc.MappingUpdateParams
	if err := decodeParams(rawParams, &params, false); err != nil {
		return nil, nil, err
	}
	mappingID := strings.TrimSpace(params.MappingID)
	if mappingID == "" {
		return nil, nil, rpcError(ipc.CodeInvalidParams, "mapping_id is required")
	}

	m, err := s.store.GetMapping(ctx, mappingID)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	prev := m

	if params.LocalRoot != nil {
		localRoot, err := validateLocalRootDir(*params.LocalRoot)
		if err != nil {
			return nil, nil, rpcError(ipc.CodeInvalidParams, err.Error())
		}
		m.LocalRoot = localRoot
	}
	if params.RemoteRoot != nil {
		remoteRoot, err := normalizeRemotePath(*params.RemoteRoot)
		if err != nil {
			return nil, nil, rpcError(ipc.CodeInvalidParams, err.Error())
		}
		m.RemoteRoot = remoteRoot
	}
	if params.RemoteDriveID != nil {
		m.RemoteDriveID = strings.TrimSpace(*params.RemoteDriveID)
	}
	if params.RemoteDriveType != nil {
		m.RemoteDriveType = strings.TrimSpace(*params.RemoteDriveType)
	}
	if params.RemoteRootID != nil {
		m.RemoteRootID = strings.TrimSpace(*params.RemoteRootID)
	}
	if params.Mode != nil {
		m.Mode = strings.TrimSpace(*params.Mode)
	}
	if params.BackupDeleteRemote != nil {
		m.BackupDeleteRemote = *params.BackupDeleteRemote
	}
	if params.DownloadDeleteLocal != nil {
		m.DownloadDeleteLocal = *params.DownloadDeleteLocal
	}
	if params.SelectiveDefault != nil {
		m.SelectiveDefault = strings.TrimSpace(*params.SelectiveDefault)
	}
	if params.ConflictPolicy != nil {
		m.ConflictPolicy = strings.TrimSpace(*params.ConflictPolicy)
	}
	if params.PollIntervalSec != nil {
		if *params.PollIntervalSec < 0 {
			return nil, nil, rpcError(ipc.CodeInvalidParams, "poll_interval_sec must be >= 0")
		}
		m.PollIntervalSec = *params.PollIntervalSec
	}
	if params.Paused != nil {
		m.Paused = *params.Paused
		if m.Paused {
			m.Status = "paused"
		} else if m.Status == "paused" {
			m.Status = state.StatusIdle
		}
	}

	var prevRulesPtr *[]state.SelectiveRule
	var nextRulesPtr *[]state.SelectiveRule
	if params.SelectiveRules != nil {
		prevRules, err := s.store.ListSelectiveRules(ctx, mappingID)
		if err != nil {
			return nil, nil, toRPCError(err)
		}
		prevRulesPtr = &prevRules
		nextRules := toStateSelectiveRules(mappingID, *params.SelectiveRules)
		nextRulesPtr = &nextRules
	}

	updated, err := s.store.UpdateMappingWithRules(ctx, m, nextRulesPtr)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	rootsChanged := prev.LocalRoot != updated.LocalRoot ||
		prev.RemoteRoot != updated.RemoteRoot ||
		prev.RemoteDriveID != updated.RemoteDriveID ||
		prev.RemoteDriveType != updated.RemoteDriveType ||
		prev.RemoteRootID != updated.RemoteRootID
	secrets := s.accountSecrets(ctx, updated.AccountID)
	if err := s.coord.ReloadMappingWithReset(ctx, updated.ID, rootsChanged); err != nil {
		var rollbackErrs []error
		if _, rbErr := s.store.UpdateMappingWithRules(s.ctx, prev, prevRulesPtr); rbErr != nil {
			rollbackErrs = append(rollbackErrs, rbErr)
		} else if rbReloadErr := s.coord.ReloadMapping(s.ctx, prev.ID); rbReloadErr != nil {
			rollbackErrs = append(rollbackErrs, rbReloadErr)
		}
		if len(rollbackErrs) > 0 {
			return nil, nil, toRPCError(errors.Join(append([]error{err}, rollbackErrs...)...), secrets...)
		}
		return nil, nil, toRPCError(err, secrets...)
	}
	if !updated.Paused {
		if err := s.store.SetSetting(ctx, "global_paused", "false"); err != nil {
			return nil, nil, toRPCError(err)
		}
	}
	return s.buildMappingInfo(ctx, updated, secrets...), nil, nil
}

func (s *Server) handleMappingDelete(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params ipc.MappingIDParams
	if err := decodeParams(rawParams, &params, false); err != nil {
		return nil, nil, err
	}
	mappingID := strings.TrimSpace(params.MappingID)
	if mappingID == "" {
		return nil, nil, rpcError(ipc.CodeInvalidParams, "mapping_id is required")
	}
	if _, err := s.store.GetMapping(ctx, mappingID); err != nil {
		return nil, nil, toRPCError(err)
	}

	// Stop actor and flush BatchWriter before deleting SQLite rows.
	if err := s.coord.RemoveMapping(ctx, mappingID); err != nil {
		return nil, nil, toRPCError(err)
	}
	if err := s.store.DeleteMapping(ctx, mappingID); err != nil {
		return nil, nil, toRPCError(err)
	}
	return struct{}{}, nil, nil
}

func (s *Server) handleMappingPause(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params ipc.MappingIDParams
	if err := decodeParams(rawParams, &params, false); err != nil {
		return nil, nil, err
	}
	mappingID := strings.TrimSpace(params.MappingID)
	if mappingID == "" {
		return nil, nil, rpcError(ipc.CodeInvalidParams, "mapping_id is required")
	}
	if _, err := s.store.GetMapping(ctx, mappingID); err != nil {
		return nil, nil, toRPCError(err)
	}
	if err := s.coord.PauseMapping(ctx, mappingID); err != nil {
		return nil, nil, toRPCError(err)
	}
	m, err := s.store.GetMapping(ctx, mappingID)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	return s.buildMappingInfo(ctx, m, s.accountSecrets(ctx, m.AccountID)...), nil, nil
}

func (s *Server) handleMappingResume(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params ipc.MappingIDParams
	if err := decodeParams(rawParams, &params, false); err != nil {
		return nil, nil, err
	}
	mappingID := strings.TrimSpace(params.MappingID)
	if mappingID == "" {
		return nil, nil, rpcError(ipc.CodeInvalidParams, "mapping_id is required")
	}
	existing, err := s.store.GetMapping(ctx, mappingID)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	secrets := s.accountSecrets(ctx, existing.AccountID)
	if err := s.coord.ResumeMapping(ctx, mappingID); err != nil {
		return nil, nil, toRPCError(err, secrets...)
	}
	if err := s.store.SetSetting(ctx, "global_paused", "false"); err != nil {
		return nil, nil, toRPCError(err)
	}
	m, err := s.store.GetMapping(ctx, mappingID)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	return s.buildMappingInfo(ctx, m, secrets...), nil, nil
}

func (s *Server) handleRemoteListDrives(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params ipc.RemoteListDrivesParams
	if err := decodeParams(rawParams, &params, false); err != nil {
		return nil, nil, err
	}
	accountID := strings.TrimSpace(params.AccountID)
	if accountID == "" {
		return nil, nil, rpcError(ipc.CodeInvalidParams, "account_id is required")
	}
	if s.discoverer == nil {
		return nil, nil, rpcError(ipc.CodeInvalidState, "drive discoverer is not configured")
	}

	acct, err := s.store.GetAccount(ctx, accountID)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	secrets := s.accountSecrets(ctx, acct.ID)

	drives, err := s.discoverer.ListDrives(ctx, acct, strings.TrimSpace(params.SiteID))
	if err != nil {
		return nil, nil, toRPCError(err, secrets...)
	}

	out := make([]ipc.RemoteDriveInfo, 0, len(drives))
	for _, d := range drives {
		out = append(out, ipc.RemoteDriveInfo{
			ID:        d.ID,
			DriveType: d.DriveType,
			RootID:    d.RootID,
			Name:      d.Name,
			WebURL:    d.WebURL,
			Owner:     d.Owner,
			ReadOnly:  d.ReadOnly,
			IsShared:  d.IsShared,
			IsDefault: d.IsDefault,
		})
	}
	return ipc.RemoteListDrivesResult{Drives: out}, nil, nil
}

func (s *Server) handleRemoteSearchSites(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params ipc.RemoteSearchSitesParams
	if err := decodeParams(rawParams, &params, false); err != nil {
		return nil, nil, err
	}
	accountID := strings.TrimSpace(params.AccountID)
	if accountID == "" {
		return nil, nil, rpcError(ipc.CodeInvalidParams, "account_id is required")
	}
	query := strings.TrimSpace(params.Query)
	if query == "" {
		return nil, nil, rpcError(ipc.CodeInvalidParams, "query is required")
	}
	if s.discoverer == nil {
		return nil, nil, rpcError(ipc.CodeInvalidState, "drive discoverer is not configured")
	}

	acct, err := s.store.GetAccount(ctx, accountID)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	secrets := s.accountSecrets(ctx, acct.ID)

	sites, err := s.discoverer.SearchSites(ctx, acct, query)
	if err != nil {
		return nil, nil, toRPCError(err, secrets...)
	}

	out := make([]ipc.RemoteSiteInfo, 0, len(sites))
	for _, site := range sites {
		out = append(out, ipc.RemoteSiteInfo{
			ID:     site.ID,
			Name:   site.Name,
			WebURL: site.WebURL,
		})
	}
	return ipc.RemoteSearchSitesResult{Sites: out}, nil, nil
}

func (s *Server) handleRemoteListTree(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params ipc.RemoteListTreeParams
	if err := decodeParams(rawParams, &params, false); err != nil {
		return nil, nil, err
	}
	accountID := strings.TrimSpace(params.AccountID)
	if accountID == "" {
		return nil, nil, rpcError(ipc.CodeInvalidParams, "account_id is required")
	}
	if s.storeFactory == nil {
		return nil, nil, rpcError(ipc.CodeInvalidState, "store factory is not configured")
	}

	acct, err := s.store.GetAccount(ctx, accountID)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	secrets := s.accountSecrets(ctx, acct.ID)

	basePath, err := normalizeRemotePath(params.Path)
	if err != nil {
		return nil, nil, rpcError(ipc.CodeInvalidParams, err.Error(), secrets...)
	}

	remote, err := s.storeFactory(ctx, acct, state.Mapping{
		AccountID:       acct.ID,
		RemoteDriveID:   strings.TrimSpace(params.RemoteDriveID),
		RemoteDriveType: strings.TrimSpace(params.RemoteDriveType),
		RemoteRootID:    strings.TrimSpace(params.RemoteRootID),
	})
	if err != nil {
		return nil, nil, toRPCError(err, secrets...)
	}

	var rawEntries []backend.RemoteEntry
	if !params.Recursive {
		if dl, ok := remote.(backend.DirLister); ok {
			rawEntries, err = dl.ListDir(ctx, basePath)
		} else {
			rawEntries, err = remote.List(ctx, basePath)
		}
	} else {
		rawEntries, err = remote.List(ctx, basePath)
	}
	if err != nil {
		return nil, nil, toRPCError(err, secrets...)
	}

	entries := make([]ipc.RemoteTreeEntry, 0, len(rawEntries))
	prefix := ""
	if basePath != "" {
		prefix = basePath + "/"
	}
	for _, e := range rawEntries {
		rel := e.RelPath
		sub := rel
		if basePath != "" {
			if rel == basePath {
				continue
			}
			if !strings.HasPrefix(rel, prefix) {
				continue
			}
			sub = strings.TrimPrefix(rel, prefix)
		}
		if sub == "" {
			continue
		}
		if !params.Recursive && strings.Contains(sub, "/") {
			continue
		}
		var modPtr *time.Time
		if !e.ModTime.IsZero() {
			t := e.ModTime
			modPtr = &t
		}
		entries = append(entries, ipc.RemoteTreeEntry{
			RelPath:   rel,
			RemoteID:  e.RemoteID,
			IsDir:     e.IsDir,
			Size:      e.Size,
			ModTime:   modPtr,
			ReadOnly:  e.ReadOnly,
			Owner:     e.Owner,
			DriveID:   e.DriveID,
			DriveType: e.DriveType,
			RootID:    e.RootID,
		})
	}
	return ipc.RemoteListTreeResult{Entries: entries}, nil, nil
}

func (s *Server) handleSelectiveSyncGet(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params ipc.SelectiveSyncGetParams
	if err := decodeParams(rawParams, &params, false); err != nil {
		return nil, nil, err
	}
	mappingID := strings.TrimSpace(params.MappingID)
	if mappingID == "" {
		return nil, nil, rpcError(ipc.CodeInvalidParams, "mapping_id is required")
	}
	if _, err := s.store.GetMapping(ctx, mappingID); err != nil {
		return nil, nil, toRPCError(err)
	}
	rules, err := s.store.ListSelectiveRules(ctx, mappingID)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	return ipc.SelectiveSyncGetResult{
		MappingID: mappingID,
		Rules:     toSelectiveDTOs(rules),
	}, nil, nil
}

func (s *Server) handleSelectiveSyncSet(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params ipc.SelectiveSyncSetParams
	if err := decodeParams(rawParams, &params, false); err != nil {
		return nil, nil, err
	}
	mappingID := strings.TrimSpace(params.MappingID)
	if mappingID == "" {
		return nil, nil, rpcError(ipc.CodeInvalidParams, "mapping_id is required")
	}
	if _, err := s.store.GetMapping(ctx, mappingID); err != nil {
		return nil, nil, toRPCError(err)
	}

	rules := toStateSelectiveRules(mappingID, params.Rules)
	if err := s.store.SetSelectiveRules(ctx, mappingID, rules); err != nil {
		return nil, nil, toRPCError(err)
	}
	s.coord.NotifyMappingChanged(mappingID)

	saved, err := s.store.ListSelectiveRules(ctx, mappingID)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	return ipc.SelectiveSyncGetResult{
		MappingID: mappingID,
		Rules:     toSelectiveDTOs(saved),
	}, nil, nil
}

func (s *Server) buildIgnoreGetResult(ctx context.Context, scope string) (ipc.IgnoreGetResult, error) {
	rules, err := s.store.ListIgnoreRules(ctx, scope)
	if err != nil {
		return ipc.IgnoreGetResult{}, err
	}
	opts, err := s.store.GetIgnoreOptions(ctx, scope)
	if err != nil {
		return ipc.IgnoreGetResult{}, err
	}
	globalOpts, err := s.store.GetIgnoreOptions(ctx, state.ScopeGlobal)
	if err != nil {
		return ipc.IgnoreGetResult{}, err
	}
	effGI, effSI, err := s.store.ResolveIgnoreOptions(ctx, scope)
	if err != nil {
		return ipc.IgnoreGetResult{}, err
	}
	patterns := make([]string, 0, len(rules))
	for _, r := range rules {
		patterns = append(patterns, r.Pattern)
	}
	return ipc.IgnoreGetResult{
		Scope:                      scope,
		Patterns:                   patterns,
		RespectGitignore:           opts.RespectGitignore,
		RespectSyncignore:          opts.RespectSyncignore,
		GlobalRespectGitignore:     globalOpts.RespectGitignore == state.IgnoreOptionEnabled,
		GlobalRespectSyncignore:    globalOpts.RespectSyncignore == state.IgnoreOptionEnabled,
		EffectiveRespectGitignore:  effGI,
		EffectiveRespectSyncignore: effSI,
	}, nil
}

func (s *Server) handleIgnoreGet(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params ipc.IgnoreGetParams
	if err := decodeParams(rawParams, &params, true); err != nil {
		return nil, nil, err
	}
	scope := strings.TrimSpace(params.Scope)
	if scope == "" {
		scope = state.ScopeGlobal
	}
	if scope != state.ScopeGlobal {
		if _, err := s.store.GetMapping(ctx, scope); err != nil {
			return nil, nil, toRPCError(err)
		}
	}
	res, err := s.buildIgnoreGetResult(ctx, scope)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	return res, nil, nil
}

func (s *Server) handleIgnoreSet(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params ipc.IgnoreSetParams
	if err := decodeParams(rawParams, &params, false); err != nil {
		return nil, nil, err
	}
	scope := strings.TrimSpace(params.Scope)
	if scope == "" {
		scope = state.ScopeGlobal
	}
	if scope != state.ScopeGlobal {
		if _, err := s.store.GetMapping(ctx, scope); err != nil {
			return nil, nil, toRPCError(err)
		}
	}

	updatePatterns := params.Patterns != nil || (params.RespectGitignore == nil && params.RespectSyncignore == nil)
	if updatePatterns {
		if _, err := ignore.NewMatcher(params.Patterns); err != nil {
			return nil, nil, rpcError(ipc.CodeInvalidParams, err.Error())
		}
	}

	opts, err := s.store.GetIgnoreOptions(ctx, scope)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	if params.RespectGitignore != nil {
		v := strings.ToLower(strings.TrimSpace(*params.RespectGitignore))
		if v == "" {
			return nil, nil, rpcError(ipc.CodeInvalidParams, "respect_gitignore cannot be empty")
		}
		opts.RespectGitignore = v
	}
	if params.RespectSyncignore != nil {
		v := strings.ToLower(strings.TrimSpace(*params.RespectSyncignore))
		if v == "" {
			return nil, nil, rpcError(ipc.CodeInvalidParams, "respect_syncignore cannot be empty")
		}
		opts.RespectSyncignore = v
	}

	var rules []state.IgnoreRule
	if updatePatterns {
		rules = make([]state.IgnoreRule, len(params.Patterns))
		for i, pat := range params.Patterns {
			rules[i] = state.IgnoreRule{
				Scope:     scope,
				Pattern:   pat,
				SortOrder: i,
			}
		}
	}
	if err := s.store.SetIgnoreConfig(ctx, scope, rules, updatePatterns, opts); err != nil {
		return nil, nil, toRPCError(err)
	}

	if scope == state.ScopeGlobal {
		if err := s.coord.ReloadAllMappings(ctx); err != nil {
			return nil, nil, toRPCError(err, s.allAccountSecrets(ctx)...)
		}
	} else {
		if err := s.coord.ReloadMapping(ctx, scope); err != nil {
			return nil, nil, toRPCError(err, s.secretsForMapping(ctx, scope)...)
		}
	}

	res, err := s.buildIgnoreGetResult(ctx, scope)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	return res, nil, nil
}

func validateLocalRootDir(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("local_root is required")
	}
	abs, err := filepath.Abs(trimmed)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(abs)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", errors.New("local_root must be an existing directory")
	}
	return filepath.Clean(abs), nil
}

func normalizeRemotePath(raw string) (string, error) {
	s := strings.TrimSpace(strings.ReplaceAll(raw, "\\", "/"))
	s = strings.Trim(s, "/")
	if s == "" || s == "." {
		return "", nil
	}
	return pathutil.NormalizeRelPath(s)
}

func toStateSelectiveRules(mappingID string, dtos []ipc.SelectiveRuleDTO) []state.SelectiveRule {
	out := make([]state.SelectiveRule, len(dtos))
	for i, r := range dtos {
		out[i] = state.SelectiveRule{
			MappingID:           mappingID,
			RelPath:             r.RelPath,
			Rule:                strings.TrimSpace(r.Rule),
			AutoSyncNewChildren: r.AutoSyncNewChildren,
		}
	}
	return out
}

func toSelectiveDTOs(rules []state.SelectiveRule) []ipc.SelectiveRuleDTO {
	out := make([]ipc.SelectiveRuleDTO, 0, len(rules))
	for _, r := range rules {
		out = append(out, ipc.SelectiveRuleDTO{
			RelPath:             r.RelPath,
			Rule:                r.Rule,
			AutoSyncNewChildren: r.AutoSyncNewChildren,
		})
	}
	return out
}
