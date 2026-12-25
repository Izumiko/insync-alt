package ipcclient

import (
	"context"

	"insync-alt/pkg/ipc"
)

type mappingListParams struct {
	AccountID string `json:"account_id,omitempty"`
}

func (c *Client) Ping(ctx context.Context) (ipc.PingResult, error) {
	var res ipc.PingResult
	err := c.Call(ctx, ipc.MethodDaemonPing, nil, &res)
	return res, err
}

func (c *Client) DaemonStatus(ctx context.Context) (ipc.DaemonStatusResult, error) {
	var res ipc.DaemonStatusResult
	err := c.Call(ctx, ipc.MethodDaemonStatus, nil, &res)
	return res, err
}

func (c *Client) ShutdownDaemon(ctx context.Context) (ipc.ShutdownResult, error) {
	var res ipc.ShutdownResult
	err := c.Call(ctx, ipc.MethodDaemonShutdown, nil, &res)
	return res, err
}

func (c *Client) ListAccounts(ctx context.Context) ([]ipc.AccountInfo, error) {
	var res ipc.AccountListResult
	if err := c.Call(ctx, ipc.MethodAccountList, nil, &res); err != nil {
		return nil, err
	}
	return res.Accounts, nil
}

func (c *Client) StartOAuth(ctx context.Context, params ipc.StartOAuthParams) (ipc.StartOAuthResult, error) {
	var res ipc.StartOAuthResult
	err := c.Call(ctx, ipc.MethodAccountStartOAuth, params, &res)
	return res, err
}

func (c *Client) CompleteOAuth(ctx context.Context, params ipc.CompleteOAuthParams) (ipc.CompleteOAuthResult, error) {
	var res ipc.CompleteOAuthResult
	if err := c.Call(ctx, ipc.MethodAccountCompleteOAuth, params, &res); err != nil {
		return res, err
	}
	c.bestEffortRefresh(ctx)
	return res, nil
}

func (c *Client) AddWebDAV(ctx context.Context, params ipc.AddWebDAVParams) (ipc.AddWebDAVResult, error) {
	var res ipc.AddWebDAVResult
	if err := c.Call(ctx, ipc.MethodAccountAddWebDAV, params, &res); err != nil {
		return res, err
	}
	c.bestEffortRefresh(ctx)
	return res, nil
}

func (c *Client) RemoveAccount(ctx context.Context, accountID string) error {
	if err := c.Call(ctx, ipc.MethodAccountRemove, ipc.AccountRemoveParams{AccountID: accountID}, nil); err != nil {
		return err
	}
	c.bestEffortRefresh(ctx)
	return nil
}

func (c *Client) ReauthAccount(ctx context.Context, params ipc.AccountReauthParams) (ipc.AccountReauthResult, error) {
	var res ipc.AccountReauthResult
	if err := c.Call(ctx, ipc.MethodAccountReauth, params, &res); err != nil {
		return res, err
	}
	c.bestEffortRefresh(ctx)
	return res, nil
}

func (c *Client) SetAccountProxy(ctx context.Context, params ipc.AccountSetProxyParams) (ipc.AccountSetProxyResult, error) {
	var res ipc.AccountSetProxyResult
	if err := c.Call(ctx, ipc.MethodAccountSetProxy, params, &res); err != nil {
		return res, err
	}
	c.bestEffortRefresh(ctx)
	return res, nil
}

func (c *Client) ListMappings(ctx context.Context, accountID string) ([]ipc.MappingInfo, error) {
	var res ipc.MappingListResult
	if err := c.Call(ctx, ipc.MethodMappingList, mappingListParams{AccountID: accountID}, &res); err != nil {
		return nil, err
	}
	return res.Mappings, nil
}

func (c *Client) CreateMapping(ctx context.Context, params ipc.MappingCreateParams) (ipc.MappingInfo, error) {
	var res ipc.MappingInfo
	if err := c.Call(ctx, ipc.MethodMappingCreate, params, &res); err != nil {
		return res, err
	}
	c.bestEffortRefresh(ctx)
	return res, nil
}

func (c *Client) UpdateMapping(ctx context.Context, params ipc.MappingUpdateParams) (ipc.MappingInfo, error) {
	var res ipc.MappingInfo
	if err := c.Call(ctx, ipc.MethodMappingUpdate, params, &res); err != nil {
		return res, err
	}
	c.bestEffortRefresh(ctx)
	return res, nil
}

func (c *Client) DeleteMapping(ctx context.Context, mappingID string) error {
	if err := c.Call(ctx, ipc.MethodMappingDelete, ipc.MappingIDParams{MappingID: mappingID}, nil); err != nil {
		return err
	}
	c.bestEffortRefresh(ctx)
	return nil
}

func (c *Client) PauseMapping(ctx context.Context, mappingID string) (ipc.MappingInfo, error) {
	var res ipc.MappingInfo
	if err := c.Call(ctx, ipc.MethodMappingPause, ipc.MappingIDParams{MappingID: mappingID}, &res); err != nil {
		return res, err
	}
	c.bestEffortRefresh(ctx)
	return res, nil
}

func (c *Client) ResumeMapping(ctx context.Context, mappingID string) (ipc.MappingInfo, error) {
	var res ipc.MappingInfo
	if err := c.Call(ctx, ipc.MethodMappingResume, ipc.MappingIDParams{MappingID: mappingID}, &res); err != nil {
		return res, err
	}
	c.bestEffortRefresh(ctx)
	return res, nil
}

func (c *Client) ListRemoteDrives(ctx context.Context, params ipc.RemoteListDrivesParams) ([]ipc.RemoteDriveInfo, error) {
	var res ipc.RemoteListDrivesResult
	if err := c.Call(ctx, ipc.MethodRemoteListDrives, params, &res); err != nil {
		return nil, err
	}
	return res.Drives, nil
}

func (c *Client) SearchRemoteSites(ctx context.Context, params ipc.RemoteSearchSitesParams) ([]ipc.RemoteSiteInfo, error) {
	var res ipc.RemoteSearchSitesResult
	if err := c.Call(ctx, ipc.MethodRemoteSearchSites, params, &res); err != nil {
		return nil, err
	}
	return res.Sites, nil
}

func (c *Client) ListRemoteTree(ctx context.Context, params ipc.RemoteListTreeParams) ([]ipc.RemoteTreeEntry, error) {
	var res ipc.RemoteListTreeResult
	if err := c.Call(ctx, ipc.MethodRemoteListTree, params, &res); err != nil {
		return nil, err
	}
	return res.Entries, nil
}

func (c *Client) GetSelectiveSync(ctx context.Context, mappingID string) ([]ipc.SelectiveRuleDTO, error) {
	var res ipc.SelectiveSyncGetResult
	if err := c.Call(ctx, ipc.MethodSelectiveSyncGet, ipc.SelectiveSyncGetParams{MappingID: mappingID}, &res); err != nil {
		return nil, err
	}
	return res.Rules, nil
}

func (c *Client) SetSelectiveSync(ctx context.Context, mappingID string, rules []ipc.SelectiveRuleDTO) ([]ipc.SelectiveRuleDTO, error) {
	var res ipc.SelectiveSyncGetResult
	if err := c.Call(ctx, ipc.MethodSelectiveSyncSet, ipc.SelectiveSyncSetParams{
		MappingID: mappingID,
		Rules:     rules,
	}, &res); err != nil {
		return nil, err
	}
	return res.Rules, nil
}

func (c *Client) GetIgnoreRules(ctx context.Context, scope string) (ipc.IgnoreGetResult, error) {
	var res ipc.IgnoreGetResult
	err := c.Call(ctx, ipc.MethodIgnoreGet, ipc.IgnoreGetParams{Scope: scope}, &res)
	return res, err
}

func (c *Client) SetIgnoreRules(ctx context.Context, params ipc.IgnoreSetParams) (ipc.IgnoreGetResult, error) {
	var res ipc.IgnoreGetResult
	err := c.Call(ctx, ipc.MethodIgnoreSet, params, &res)
	return res, err
}

func (c *Client) ListConflicts(ctx context.Context, mappingID, status string) ([]ipc.ConflictInfo, error) {
	var res ipc.ConflictListResult
	if err := c.Call(ctx, ipc.MethodConflictList, ipc.ConflictListParams{
		MappingID: mappingID,
		Status:    status,
	}, &res); err != nil {
		return nil, err
	}
	return res.Conflicts, nil
}

func (c *Client) ResolveConflict(ctx context.Context, conflictID, resolution string) (ipc.ConflictInfo, error) {
	var res ipc.ConflictInfo
	if err := c.Call(ctx, ipc.MethodConflictResolve, ipc.ConflictResolveParams{
		ConflictID: conflictID,
		Resolution: resolution,
	}, &res); err != nil {
		return res, err
	}
	c.bestEffortRefresh(ctx)
	return res, nil
}

func (c *Client) SetConflictPolicy(ctx context.Context, mappingID, policy string) (ipc.ConflictSetPolicyParams, error) {
	var res ipc.ConflictSetPolicyParams
	if err := c.Call(ctx, ipc.MethodConflictSetPolicy, ipc.ConflictSetPolicyParams{
		MappingID: mappingID,
		Policy:    policy,
	}, &res); err != nil {
		return res, err
	}
	c.bestEffortRefresh(ctx)
	return res, nil
}

func (c *Client) ListActivities(ctx context.Context, params ipc.ActivityListParams) ([]ipc.ActivityInfo, error) {
	var res ipc.ActivityListResult
	if err := c.Call(ctx, ipc.MethodActivityList, params, &res); err != nil {
		return nil, err
	}
	return res.Activities, nil
}

func (c *Client) TriggerScan(ctx context.Context, mappingID string) error {
	return c.Call(ctx, ipc.MethodSyncTriggerScan, ipc.SyncTriggerScanParams{MappingID: mappingID}, nil)
}

func (c *Client) PauseAll(ctx context.Context) error {
	if err := c.Call(ctx, ipc.MethodSyncPauseAll, nil, nil); err != nil {
		return err
	}
	c.bestEffortRefresh(ctx)
	return nil
}

func (c *Client) ResumeAll(ctx context.Context) error {
	if err := c.Call(ctx, ipc.MethodSyncResumeAll, nil, nil); err != nil {
		return err
	}
	c.bestEffortRefresh(ctx)
	return nil
}

func (c *Client) RetryAll(ctx context.Context) error {
	if err := c.Call(ctx, ipc.MethodSyncRetryAll, nil, nil); err != nil {
		return err
	}
	c.bestEffortRefresh(ctx)
	return nil
}

func (c *Client) bestEffortRefresh(ctx context.Context) {
	_ = c.Refresh(ctx)
}
