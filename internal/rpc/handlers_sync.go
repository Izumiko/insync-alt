package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"insync-alt/internal/engine"
	"insync-alt/internal/state"
	"insync-alt/pkg/ipc"
)

func (s *Server) handleConflictList(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params ipc.ConflictListParams
	if err := decodeParams(rawParams, &params, true); err != nil {
		return nil, nil, err
	}
	status := strings.TrimSpace(params.Status)
	if status != "" && status != state.ConflictPending && status != state.ConflictResolved {
		return nil, nil, rpcError(ipc.CodeInvalidParams, "unsupported conflict status filter: "+status)
	}
	conflicts, err := s.store.ListConflicts(ctx, strings.TrimSpace(params.MappingID), status)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	out := make([]ipc.ConflictInfo, 0, len(conflicts))
	for _, c := range conflicts {
		out = append(out, toConflictInfo(c))
	}
	return ipc.ConflictListResult{Conflicts: out}, nil, nil
}

func (s *Server) handleConflictResolve(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params ipc.ConflictResolveParams
	if err := decodeParams(rawParams, &params, false); err != nil {
		return nil, nil, err
	}
	conflictID := strings.TrimSpace(params.ConflictID)
	resolution := strings.TrimSpace(params.Resolution)
	if conflictID == "" {
		return nil, nil, rpcError(ipc.CodeInvalidParams, "conflict_id is required")
	}
	switch resolution {
	case "keep_local", "keep_remote", "keep_both":
	default:
		return nil, nil, rpcError(ipc.CodeInvalidParams, "unsupported resolution: "+resolution)
	}

	c, err := s.store.GetConflict(ctx, conflictID)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	if c.Status != state.ConflictPending {
		return nil, nil, rpcError(ipc.CodeConflict, "conflict is already "+c.Status)
	}
	m, err := s.store.GetMapping(ctx, c.MappingID)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	if m.Mode == state.ModeBackup && resolution == "keep_remote" {
		return nil, nil, rpcError(ipc.CodeConflict, "keep_remote resolution is forbidden on backup mapping")
	}
	if m.Mode == state.ModeDownload && resolution == "keep_local" {
		return nil, nil, rpcError(ipc.CodeConflict, "keep_local resolution is forbidden on download mapping")
	}

	if err := s.coord.ResolveConflict(ctx, conflictID, resolution); err != nil {
		return nil, nil, toRPCError(err, s.accountSecrets(ctx, m.AccountID)...)
	}
	resolved, err := s.store.GetConflict(ctx, conflictID)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	return toConflictInfo(resolved), nil, nil
}

func (s *Server) handleConflictSetPolicy(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params ipc.ConflictSetPolicyParams
	if err := decodeParams(rawParams, &params, false); err != nil {
		return nil, nil, err
	}
	policy := strings.TrimSpace(params.Policy)
	switch policy {
	case state.PolicyInherit, state.PolicyQueue, state.PolicyAutoRename:
	default:
		return nil, nil, rpcError(ipc.CodeInvalidParams, "unsupported conflict policy: "+policy)
	}

	mappingID := strings.TrimSpace(params.MappingID)
	if mappingID == "" || mappingID == state.ScopeGlobal {
		if policy == state.PolicyInherit {
			return nil, nil, rpcError(ipc.CodeInvalidParams, "global default_conflict_policy cannot be inherit")
		}
		if err := s.store.SetSetting(ctx, "default_conflict_policy", policy); err != nil {
			return nil, nil, toRPCError(err)
		}
		if mappings, err := s.store.ListMappings(ctx); err == nil {
			for _, m := range mappings {
				if m.ConflictPolicy == state.PolicyInherit {
					s.coord.NotifyMappingChanged(m.ID)
				}
			}
		}
		return ipc.ConflictSetPolicyParams{MappingID: "", Policy: policy}, nil, nil
	}

	m, err := s.store.GetMapping(ctx, mappingID)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	m.ConflictPolicy = policy
	updated, err := s.store.UpdateMapping(ctx, m)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	s.coord.NotifyMappingChanged(updated.ID)
	return ipc.ConflictSetPolicyParams{MappingID: updated.ID, Policy: updated.ConflictPolicy}, nil, nil
}

func (s *Server) handleActivityList(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params ipc.ActivityListParams
	if err := decodeParams(rawParams, &params, true); err != nil {
		return nil, nil, err
	}
	if params.Limit < 0 || params.Offset < 0 {
		return nil, nil, rpcError(ipc.CodeInvalidParams, "limit and offset must be >= 0")
	}

	fetchLimit := 0
	if params.Limit > 0 {
		if params.Limit > int(^uint(0)>>1)-params.Offset {
			return nil, nil, rpcError(ipc.CodeInvalidParams, "limit + offset overflow")
		}
		fetchLimit = params.Limit + params.Offset
	}
	mappingID := strings.TrimSpace(params.MappingID)
	rows, err := s.store.ListActivities(ctx, mappingID, fetchLimit)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	if params.Offset >= len(rows) {
		return ipc.ActivityListResult{Activities: []ipc.ActivityInfo{}}, nil, nil
	}
	rows = rows[params.Offset:]
	if params.Limit > 0 && len(rows) > params.Limit {
		rows = rows[:params.Limit]
	}

	secrets := s.secretsForMapping(ctx, mappingID)
	out := make([]ipc.ActivityInfo, 0, len(rows))
	for _, ev := range rows {
		out = append(out, toActivityInfo(ev, secrets...))
	}
	return ipc.ActivityListResult{Activities: out}, nil, nil
}

func (s *Server) handleSyncTriggerScan(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params ipc.SyncTriggerScanParams
	if err := decodeParams(rawParams, &params, true); err != nil {
		return nil, nil, err
	}
	mappingID := strings.TrimSpace(params.MappingID)
	if mappingID != "" {
		m, err := s.store.GetMapping(ctx, mappingID)
		if err != nil {
			return nil, nil, toRPCError(err)
		}
		if m.Paused || s.coord.MappingState(m.ID) == engine.StatePaused {
			return nil, nil, rpcError(ipc.CodePaused, "mapping is paused")
		}
		if err := s.coord.TriggerScan(ctx, mappingID); err != nil {
			return nil, nil, toRPCError(err, s.accountSecrets(ctx, m.AccountID)...)
		}
		return struct{}{}, nil, nil
	}

	mappings, err := s.store.ListMappings(ctx)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	var errs []error
	var secrets []string
	for _, m := range mappings {
		if m.Paused || s.coord.MappingState(m.ID) == engine.StatePaused {
			continue
		}
		if err := s.coord.TriggerScan(ctx, m.ID); err != nil {
			secrets = append(secrets, s.accountSecrets(ctx, m.AccountID)...)
			errs = append(errs, err)
		}
	}
	if err := errors.Join(errs...); err != nil {
		return nil, nil, toRPCError(err, secrets...)
	}
	return struct{}{}, nil, nil
}

func (s *Server) handleSyncPauseAll(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params struct{}
	if err := decodeParams(rawParams, &params, true); err != nil {
		return nil, nil, err
	}
	if err := s.store.SetSetting(ctx, "global_paused", "true"); err != nil {
		return nil, nil, toRPCError(err)
	}
	if err := s.coord.PauseAll(ctx); err != nil {
		return nil, nil, toRPCError(err)
	}
	if s.bus != nil {
		s.bus.PublishState("", engine.StatePaused, "")
	}
	return struct{}{}, nil, nil
}

func (s *Server) handleSyncResumeAll(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params struct{}
	if err := decodeParams(rawParams, &params, true); err != nil {
		return nil, nil, err
	}
	if err := s.store.SetSetting(ctx, "global_paused", "false"); err != nil {
		return nil, nil, toRPCError(err)
	}
	if s.bus != nil {
		s.bus.PublishState("", engine.StateIdle, "")
	}
	if err := s.coord.ResumeAll(ctx); err != nil {
		return nil, nil, toRPCError(err, s.allAccountSecrets(ctx)...)
	}
	return struct{}{}, nil, nil
}

func (s *Server) handleSyncRetryAll(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params struct{}
	if err := decodeParams(rawParams, &params, true); err != nil {
		return nil, nil, err
	}
	if err := s.coord.RetryAll(ctx); err != nil {
		return nil, nil, toRPCError(err, s.allAccountSecrets(ctx)...)
	}
	return struct{}{}, nil, nil
}
