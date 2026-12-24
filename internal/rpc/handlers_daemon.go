package rpc

import (
	"context"
	"encoding/json"
	"os"
	"slices"
	"time"

	"insync-alt/internal/engine"
	"insync-alt/internal/state"
	"insync-alt/pkg/ipc"
)

func (s *Server) handleDaemonPing(_ context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params struct{}
	if err := decodeParams(rawParams, &params, true); err != nil {
		return nil, nil, err
	}
	return ipc.PingResult{
		OK:         true,
		Version:    s.version,
		PID:        os.Getpid(),
		ServerTime: time.Now().UTC(),
	}, nil, nil
}

func (s *Server) handleDaemonStatus(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params struct{}
	if err := decodeParams(rawParams, &params, true); err != nil {
		return nil, nil, err
	}

	accounts, err := s.store.ListAccounts(ctx)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	rawMappings, err := s.store.ListMappings(ctx)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	pendingConflicts, err := s.store.ListConflicts(ctx, "", state.ConflictPending)
	if err != nil {
		return nil, nil, toRPCError(err)
	}

	globalPausedVal, _, err := s.store.GetSetting(ctx, "global_paused")
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	globalPaused := globalPausedVal == "true"

	defaultPolicy, ok, err := s.store.GetSetting(ctx, "default_conflict_policy")
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	if !ok || (defaultPolicy != state.PolicyQueue && defaultPolicy != state.PolicyAutoRename) {
		defaultPolicy = state.PolicyQueue
	}

	allSecrets := s.allAccountSecrets(ctx)
	mappings := make([]ipc.MappingInfo, 0, len(rawMappings))
	for _, m := range rawMappings {
		mappings = append(mappings, s.buildMappingInfo(ctx, m, allSecrets...))
	}

	uptime := int64(time.Since(s.startedAt).Seconds())
	if uptime < 0 {
		uptime = 0
	}

	return ipc.DaemonStatusResult{
		State:                 aggregateDaemonState(globalPaused, mappings),
		Version:               s.version,
		PID:                   os.Getpid(),
		UptimeSeconds:         uptime,
		DataDir:               s.dataDir,
		Endpoint:              s.endpoint,
		GlobalPaused:          globalPaused,
		DefaultConflictPolicy: defaultPolicy,
		AccountCount:          len(accounts),
		MappingCount:          len(mappings),
		PendingConflicts:      len(pendingConflicts),
		ActiveTransfers:       convertTransfers(s.bus.SnapshotProgress()),
		Mappings:              mappings,
	}, nil, nil
}

func (s *Server) handleDaemonSubscribe(ctx context.Context, cc *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params ipc.SubscribeParams
	if err := decodeParams(rawParams, &params, true); err != nil {
		return nil, nil, err
	}

	selected := make(map[string]struct{}, len(allEventNames))
	var normalizedEvents []string
	if len(params.Events) == 0 {
		for _, name := range allEventNames {
			selected[name] = struct{}{}
		}
		normalizedEvents = slices.Clone(allEventNames)
	} else {
		for _, name := range params.Events {
			if !slices.Contains(allEventNames, name) {
				return nil, nil, rpcError(ipc.CodeInvalidParams, "unknown event type: "+name)
			}
			if _, dup := selected[name]; !dup {
				selected[name] = struct{}{}
				normalizedEvents = append(normalizedEvents, name)
			}
		}
	}

	if s.bus == nil {
		return nil, nil, rpcError(ipc.CodeInvalidState, "progress bus is not configured")
	}

	evCh, unsub := s.bus.Subscribe()
	subCtx, subCancel := context.WithCancel(ctx)
	cc.setSubscription(subCancel, unsub)

	postWrite := func(writeOK bool) {
		if !writeOK {
			cc.clearSubscription()
			return
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			cc.clearSubscription()
			return
		}
		s.wg.Add(1)
		s.mu.Unlock()

		go func() {
			defer s.wg.Done()
			defer unsub()
			for {
				select {
				case <-subCtx.Done():
					return
				case <-s.ctx.Done():
					return
				case ev, ok := <-evCh:
					if !ok {
						return
					}
					notif, ok := s.convertBusEvent(ev)
					if !ok {
						continue
					}
					if _, want := selected[notif.Method]; !want {
						continue
					}
					if err := cc.codec.WriteJSON(notif); err != nil {
						return
					}
				}
			}
		}()
	}

	return ipc.SubscribeResult{
		Subscribed: true,
		Events:     normalizedEvents,
	}, postWrite, nil
}

func (s *Server) handleDaemonShutdown(_ context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params struct{}
	if err := decodeParams(rawParams, &params, true); err != nil {
		return nil, nil, err
	}
	postWrite := func(writeOK bool) {
		if writeOK {
			go s.triggerShutdown()
		}
	}
	return ipc.ShutdownResult{Stopping: true}, postWrite, nil
}

func (s *Server) convertBusEvent(ev engine.BusEvent) (ipc.Notification, bool) {
	var method string
	var payload any

	switch ev.Type {
	case engine.EventStateChanged:
		method = ipc.EventStateChanged
		payload = ipc.StateChangedEvent{
			MappingID:  ev.MappingID,
			State:      ev.State,
			Error:      redactMessage(ev.Error, s.secretsForMapping(s.ctx, ev.MappingID)...),
			OccurredAt: ev.OccurredAt,
		}
	case engine.EventTransferProgress:
		method = ipc.EventTransferProgress
		payload = ipc.TransferProgressEvent{
			MappingID:  ev.MappingID,
			Transfers:  convertTransfers(ev.Transfers),
			OccurredAt: ev.OccurredAt,
		}
	case engine.EventConflictDetected:
		if ev.Conflict == nil {
			return ipc.Notification{}, false
		}
		method = ipc.EventConflictDetected
		payload = ipc.ConflictEvent{
			MappingID:  ev.MappingID,
			Conflict:   toConflictInfo(*ev.Conflict),
			OccurredAt: ev.OccurredAt,
		}
	case engine.EventConflictResolved:
		if ev.Conflict == nil {
			return ipc.Notification{}, false
		}
		method = ipc.EventConflictResolved
		payload = ipc.ConflictEvent{
			MappingID:  ev.MappingID,
			Conflict:   toConflictInfo(*ev.Conflict),
			OccurredAt: ev.OccurredAt,
		}
	case engine.EventActivityAdded:
		if ev.Activity == nil {
			return ipc.Notification{}, false
		}
		method = ipc.EventActivityAdded
		payload = ipc.ActivityAddedEvent{
			MappingID:  ev.MappingID,
			Activity:   toActivityInfo(*ev.Activity, s.secretsForMapping(s.ctx, ev.MappingID)...),
			OccurredAt: ev.OccurredAt,
		}
	default:
		return ipc.Notification{}, false
	}

	raw, err := json.Marshal(payload)
	if err != nil {
		return ipc.Notification{}, false
	}
	return ipc.Notification{
		JSONRPC: ipc.JSONRPCVersion,
		Method:  method,
		Params:  raw,
	}, true
}

func aggregateDaemonState(globalPaused bool, mappings []ipc.MappingInfo) string {
	if len(mappings) == 0 {
		if globalPaused {
			return engine.StatePaused
		}
		return engine.StateIdle
	}

	var hasScanning, hasDegraded, hasOffline, hasConflict, allPaused bool
	allPaused = true
	for _, m := range mappings {
		st := m.Status
		if m.Paused {
			st = engine.StatePaused
		}
		if st != engine.StatePaused {
			allPaused = false
		}
		switch st {
		case engine.StateSyncing:
			return engine.StateSyncing
		case engine.StateScanning:
			hasScanning = true
		case engine.StateDegraded:
			hasDegraded = true
		case engine.StateOffline:
			hasOffline = true
		case engine.StateConflict:
			hasConflict = true
		}
	}
	switch {
	case hasScanning:
		return engine.StateScanning
	case hasDegraded:
		return engine.StateDegraded
	case hasOffline:
		return engine.StateOffline
	case hasConflict:
		return engine.StateConflict
	case allPaused:
		return engine.StatePaused
	default:
		return engine.StateIdle
	}
}

func convertTransfers(items []engine.TransferItemProgress) []ipc.TransferProgressItem {
	if len(items) == 0 {
		return nil
	}
	out := make([]ipc.TransferProgressItem, len(items))
	for i, it := range items {
		out[i] = ipc.TransferProgressItem{
			MappingID:        it.MappingID,
			RelPath:          it.RelPath,
			Direction:        it.Direction,
			BytesTransferred: it.BytesTransferred,
			TotalBytes:       it.TotalBytes,
			BytesPerSec:      it.BytesPerSec,
			ETASeconds:       it.ETASeconds,
			UpdatedAt:        it.UpdatedAt,
		}
	}
	return out
}

func toConflictInfo(c state.Conflict) ipc.ConflictInfo {
	info := ipc.ConflictInfo{
		ID:             c.ID,
		MappingID:      c.MappingID,
		RelPath:        c.RelPath,
		Kind:           c.Kind,
		LocalMetaJSON:  c.LocalMetaJSON,
		RemoteMetaJSON: c.RemoteMetaJSON,
		Status:         c.Status,
		Resolution:     c.Resolution,
		CreatedAt:      c.CreatedAt,
	}
	if !c.ResolvedAt.IsZero() {
		t := c.ResolvedAt
		info.ResolvedAt = &t
	}
	return info
}

func toActivityInfo(a state.ActivityEvent, extraSecrets ...string) ipc.ActivityInfo {
	return ipc.ActivityInfo{
		ID:        a.ID,
		MappingID: a.MappingID,
		RelPath:   a.RelPath,
		Kind:      a.Kind,
		Message:   redactMessage(a.Message, extraSecrets...),
		CreatedAt: a.CreatedAt,
	}
}
