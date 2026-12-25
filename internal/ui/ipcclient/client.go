package ipcclient

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"insync-alt/pkg/ipc"
)

// ErrDisconnected is returned by Call and Refresh when no live IPC connection is attached.
var ErrDisconnected = errors.New("ipcclient: disconnected from syncd")

// Options configures a long-lived Client.
type Options struct {
	Endpoint         string
	SyncdBin         string
	NoAutostart      bool
	ReconnectBase    time.Duration
	ReconnectMax     time.Duration
	AutostartTimeout time.Duration
	RequestTimeout   time.Duration
	ActivityLimit    int
	Dial             func(ctx context.Context, endpoint string) (*ipc.Client, error)
}

type streamPump struct {
	conn *ipc.Client
	done chan struct{}

	mu       sync.Mutex
	live     bool
	buffered []ipc.Notification
}

// Client maintains a reconnecting, event-buffered local IPC session to syncd.
type Client struct {
	opts        Options
	reconnectCh chan struct{}

	notifyMu sync.Mutex
	wg       sync.WaitGroup

	mu           sync.Mutex
	endpoint     string
	started      bool
	closed       bool
	lifeCancel   context.CancelFunc
	conn         *ipc.Client
	inFlightConn *ipc.Client
	snap         Snapshot
	nextSubID    uint64
	subs         map[uint64]func(Snapshot)
}

// New constructs a Client with default timing and buffer settings applied.
func New(opts Options) *Client {
	if opts.ReconnectBase <= 0 {
		opts.ReconnectBase = DefaultReconnectBase
	}
	if opts.ReconnectMax <= 0 {
		opts.ReconnectMax = DefaultReconnectMax
	}
	if opts.ReconnectMax < opts.ReconnectBase {
		opts.ReconnectMax = opts.ReconnectBase
	}
	if opts.AutostartTimeout <= 0 {
		opts.AutostartTimeout = DefaultAutostartTimeout
	}
	if opts.RequestTimeout <= 0 {
		opts.RequestTimeout = DefaultRequestTimeout
	}
	if opts.ActivityLimit <= 0 {
		opts.ActivityLimit = DefaultActivityLimit
	}
	if opts.Dial == nil {
		opts.Dial = ipc.DialClient
	}
	return &Client{
		opts:        opts,
		reconnectCh: make(chan struct{}, 1),
		subs:        make(map[uint64]func(Snapshot)),
	}
}

// Start resolves the IPC endpoint, attempts an initial dial (optionally autostarting syncd),
// hydrates synchronously when connected, and launches the background reconnect supervisor.
// It returns a non-nil error only for invalid state or endpoint resolution failure.
func (c *Client) Start(ctx context.Context) error {
	endpoint := strings.TrimSpace(c.opts.Endpoint)
	if endpoint == "" {
		resolved, err := ipc.DefaultEndpoint()
		if err != nil {
			return fmt.Errorf("ipcclient: resolve default endpoint: %w", err)
		}
		endpoint = resolved
	}

	lifeCtx, lifeCancel := context.WithCancel(ctx)

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		lifeCancel()
		return errors.New("ipcclient: client is closed")
	}
	if c.started {
		c.mu.Unlock()
		lifeCancel()
		return nil
	}
	c.started = true
	c.endpoint = endpoint
	c.lifeCancel = lifeCancel
	c.snap.Connecting = true
	c.snap.UpdatedAt = time.Now().UTC()
	connectingSnap := c.snap.Clone()
	c.mu.Unlock()

	c.notify(connectingSnap)

	conn, err := c.dialOnce(lifeCtx)
	if err != nil && !c.opts.NoAutostart && lifeCtx.Err() == nil {
		conn, err = c.autostartAndDial(lifeCtx)
	}

	var pump *streamPump
	if err == nil {
		pump, err = c.hydrateAndAttach(lifeCtx, conn)
	}
	if err != nil {
		c.setDisconnected(err.Error())
	}

	c.wg.Add(1)
	go c.supervise(lifeCtx, pump)
	return nil
}

// Close stops the reconnect supervisor, closes any active IPC connection, and waits for exit.
// Close is idempotent and never sends daemon.shutdown.
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		c.wg.Wait()
		return nil
	}
	c.closed = true
	cancel := c.lifeCancel
	conn := c.conn
	inFlight := c.inFlightConn
	c.conn = nil
	c.inFlightConn = nil
	c.snap.Connected = false
	c.snap.Connecting = false
	c.snap.UpdatedAt = time.Now().UTC()
	snapClone := c.snap.Clone()
	c.mu.Unlock()

	if cancel != nil {
		cancel()
	}

	var closeErr error
	if conn != nil {
		closeErr = errors.Join(closeErr, conn.Close())
	}
	if inFlight != nil && inFlight != conn {
		closeErr = errors.Join(closeErr, inFlight.Close())
	}
	c.wg.Wait()
	c.notify(snapClone)
	return closeErr
}

// Snapshot returns a deep copy of the latest cached state.
func (c *Client) Snapshot() Snapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.snap.Clone()
}

// Connected reports whether a hydrated IPC connection is currently attached.
func (c *Client) Connected() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.snap.Connected
}

// Endpoint returns the resolved IPC endpoint once Start has succeeded.
func (c *Client) Endpoint() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.endpoint
}

// Subscribe registers fn to receive cloned Snapshot updates outside internal mutexes.
func (c *Client) Subscribe(fn func(Snapshot)) func() {
	if fn == nil {
		return func() {}
	}
	c.mu.Lock()
	c.nextSubID++
	id := c.nextSubID
	c.subs[id] = fn
	c.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			c.mu.Lock()
			delete(c.subs, id)
			c.mu.Unlock()
		})
	}
}

// TriggerReconnect wakes the backoff sleep immediately for a manual reconnect attempt.
func (c *Client) TriggerReconnect() {
	select {
	case c.reconnectCh <- struct{}{}:
	default:
	}
}

// Refresh re-reads the full daemon state snapshot over the active connection.
func (c *Client) Refresh(ctx context.Context) error {
	c.mu.Lock()
	conn := c.conn
	if conn == nil || c.closed {
		c.mu.Unlock()
		return ErrDisconnected
	}
	c.mu.Unlock()

	fresh, err := c.fetchHydrationSnapshot(ctx, conn)
	if err != nil {
		return err
	}

	c.mu.Lock()
	if c.conn != conn || c.closed {
		c.mu.Unlock()
		return ErrDisconnected
	}
	fresh.Connected = true
	fresh.Connecting = false
	fresh.LastError = ""
	fresh.UpdatedAt = time.Now().UTC()
	c.snap = fresh
	snapClone := c.snap.Clone()
	c.mu.Unlock()

	c.notify(snapClone)
	return nil
}

// Call invokes a JSON-RPC method on the currently attached connection.
func (c *Client) Call(ctx context.Context, method string, params any, resultOut any) error {
	c.mu.Lock()
	conn := c.conn
	closed := c.closed
	c.mu.Unlock()
	if conn == nil || closed {
		return ErrDisconnected
	}

	callCtx, cancel := c.withRequestTimeout(ctx)
	defer cancel()
	return conn.Call(callCtx, method, params, resultOut)
}

func (c *Client) dialOnce(ctx context.Context) (*ipc.Client, error) {
	return c.opts.Dial(ctx, c.Endpoint())
}

func (c *Client) autostartAndDial(ctx context.Context) (*ipc.Client, error) {
	bin, err := ResolveSyncdBinary(c.opts.SyncdBin)
	if err != nil {
		return nil, err
	}
	if err := autostartSyncd(bin, c.Endpoint()); err != nil {
		return nil, err
	}

	autostartCtx, cancel := context.WithTimeout(ctx, c.opts.AutostartTimeout)
	defer cancel()

	var lastErr error
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		probeCtx, probeCancel := context.WithTimeout(autostartCtx, 250*time.Millisecond)
		conn, err := c.dialOnce(probeCtx)
		probeCancel()
		if err == nil {
			return conn, nil
		}
		lastErr = err
		select {
		case <-autostartCtx.Done():
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("ipcclient: timed out waiting for syncd at %s: %w", c.Endpoint(), lastErr)
		case <-ticker.C:
		}
	}
}

func (c *Client) hydrateAndAttach(ctx context.Context, conn *ipc.Client) (*streamPump, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		_ = conn.Close()
		return nil, context.Canceled
	}
	c.inFlightConn = conn
	c.mu.Unlock()

	clearInFlight := func() {
		c.mu.Lock()
		if c.inFlightConn == conn {
			c.inFlightConn = nil
		}
		c.mu.Unlock()
	}

	// Step 1: subscribe before hydrating so events emitted mid-hydration are never missed.
	subCtx, subCancel := c.withRequestTimeout(ctx)
	var subRes ipc.SubscribeResult
	err := conn.Call(subCtx, ipc.MethodDaemonSubscribe, ipc.SubscribeParams{}, &subRes)
	subCancel()
	if err != nil {
		clearInFlight()
		_ = conn.Close()
		return nil, err
	}

	// Step 2: start draining conn.Events() into the pump buffer until hydration completes.
	pump := &streamPump{
		conn: conn,
		done: make(chan struct{}),
	}
	go c.runPump(pump)

	// Step 3: fetch full baseline snapshot.
	base, err := c.fetchHydrationSnapshot(ctx, conn)
	if err != nil {
		clearInFlight()
		_ = conn.Close()
		<-pump.done
		return nil, err
	}

	// Step 4: atomically install baseline, replay buffered events, and switch pump to live mode.
	c.mu.Lock()
	if c.closed {
		if c.inFlightConn == conn {
			c.inFlightConn = nil
		}
		c.mu.Unlock()
		_ = conn.Close()
		<-pump.done
		return nil, context.Canceled
	}

	pump.mu.Lock()
	for _, notif := range pump.buffered {
		applyNotification(&base, notif, c.opts.ActivityLimit)
	}
	pump.buffered = nil
	pump.live = true
	pump.mu.Unlock()

	base.Connected = true
	base.Connecting = false
	base.LastError = ""
	base.UpdatedAt = time.Now().UTC()
	c.conn = conn
	if c.inFlightConn == conn {
		c.inFlightConn = nil
	}
	c.snap = base
	snapClone := c.snap.Clone()
	c.mu.Unlock()

	c.notify(snapClone)
	return pump, nil
}

func (c *Client) runPump(pump *streamPump) {
	defer close(pump.done)
	for notif := range pump.conn.Events() {
		pump.mu.Lock()
		if !pump.live {
			pump.buffered = append(pump.buffered, notif)
			pump.mu.Unlock()
			continue
		}
		pump.mu.Unlock()

		c.handleLiveNotification(pump.conn, notif)
	}
}

func (c *Client) handleLiveNotification(conn *ipc.Client, notif ipc.Notification) {
	c.mu.Lock()
	if c.closed || c.conn != conn {
		c.mu.Unlock()
		return
	}
	if !applyNotification(&c.snap, notif, c.opts.ActivityLimit) {
		c.mu.Unlock()
		return
	}
	snapClone := c.snap.Clone()
	c.mu.Unlock()

	c.notify(snapClone)
}

func (c *Client) fetchHydrationSnapshot(ctx context.Context, conn *ipc.Client) (Snapshot, error) {
	var (
		status     ipc.DaemonStatusResult
		accounts   ipc.AccountListResult
		mappings   ipc.MappingListResult
		conflicts  ipc.ConflictListResult
		activities ipc.ActivityListResult
	)

	call := func(method string, params any, out any) error {
		callCtx, cancel := c.withRequestTimeout(ctx)
		defer cancel()
		return conn.Call(callCtx, method, params, out)
	}

	if err := call(ipc.MethodDaemonStatus, nil, &status); err != nil {
		return Snapshot{}, err
	}
	if err := call(ipc.MethodAccountList, nil, &accounts); err != nil {
		return Snapshot{}, err
	}
	if err := call(ipc.MethodMappingList, nil, &mappings); err != nil {
		return Snapshot{}, err
	}
	if err := call(ipc.MethodConflictList, ipc.ConflictListParams{Status: ""}, &conflicts); err != nil {
		return Snapshot{}, err
	}
	if err := call(ipc.MethodActivityList, ipc.ActivityListParams{Limit: c.opts.ActivityLimit}, &activities); err != nil {
		return Snapshot{}, err
	}

	snap := Snapshot{
		Status:          status,
		Accounts:        slices.Clone(accounts.Accounts),
		Mappings:        cloneMappings(mappings.Mappings),
		Conflicts:       cloneConflicts(conflicts.Conflicts),
		Activities:      capActivities(slices.Clone(activities.Activities), c.opts.ActivityLimit),
		ActiveTransfers: slices.Clone(status.ActiveTransfers),
	}
	snap.Status.Mappings = cloneMappings(snap.Mappings)
	snap.Status.ActiveTransfers = slices.Clone(snap.ActiveTransfers)
	snap.Status.AccountCount = len(snap.Accounts)
	snap.Status.MappingCount = len(snap.Mappings)
	snap.Status.PendingConflicts = snap.PendingConflictCount()
	snap.Status.State = aggregateDaemonState(snap.Status.GlobalPaused, snap.Mappings)
	return snap, nil
}

func (c *Client) supervise(ctx context.Context, pump *streamPump) {
	defer c.wg.Done()

	for {
		if pump != nil {
			select {
			case <-ctx.Done():
				c.handleDisconnect(pump.conn)
				<-pump.done
				return
			case <-pump.done:
			}
			c.handleDisconnect(pump.conn)
			if ctx.Err() != nil {
				return
			}
			pump = nil
		}

		attempt := 0
		for pump == nil {
			timer := time.NewTimer(c.backoffDelay(attempt))
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-c.reconnectCh:
				timer.Stop()
				attempt = 0
			case <-timer.C:
			}

			c.setConnecting()
			conn, err := c.dialOnce(ctx)
			if err != nil {
				if ctx.Err() != nil {
					c.setDisconnected(ctx.Err().Error())
					return
				}
				c.setDisconnected(err.Error())
				attempt++
				continue
			}

			p, err := c.hydrateAndAttach(ctx, conn)
			if err != nil {
				if ctx.Err() != nil {
					c.setDisconnected(ctx.Err().Error())
					return
				}
				c.setDisconnected(err.Error())
				attempt++
				continue
			}
			pump = p
		}
	}
}

func (c *Client) handleDisconnect(conn *ipc.Client) {
	c.mu.Lock()
	if c.closed || c.conn != conn {
		c.mu.Unlock()
		return
	}
	c.conn = nil
	c.snap.Connected = false
	c.snap.Connecting = false
	c.snap.LastError = ErrDisconnected.Error()
	c.snap.UpdatedAt = time.Now().UTC()
	snapClone := c.snap.Clone()
	c.mu.Unlock()

	_ = conn.Close()
	c.notify(snapClone)
}

func (c *Client) setConnecting() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.snap.Connecting = true
	c.snap.UpdatedAt = time.Now().UTC()
	snapClone := c.snap.Clone()
	c.mu.Unlock()

	c.notify(snapClone)
}

func (c *Client) setDisconnected(errMsg string) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.snap.Connected = false
	c.snap.Connecting = false
	c.snap.LastError = errMsg
	c.snap.UpdatedAt = time.Now().UTC()
	snapClone := c.snap.Clone()
	c.mu.Unlock()

	c.notify(snapClone)
}

func (c *Client) notify(snap Snapshot) {
	c.notifyMu.Lock()
	defer c.notifyMu.Unlock()

	c.mu.Lock()
	if len(c.subs) == 0 {
		c.mu.Unlock()
		return
	}
	listeners := make([]func(Snapshot), 0, len(c.subs))
	for _, fn := range c.subs {
		listeners = append(listeners, fn)
	}
	c.mu.Unlock()

	for _, fn := range listeners {
		fn(snap.Clone())
	}
}

func (c *Client) backoffDelay(attempt int) time.Duration {
	delay := c.opts.ReconnectBase
	for i := 0; i < attempt && delay < c.opts.ReconnectMax; i++ {
		if delay > c.opts.ReconnectMax/2 {
			delay = c.opts.ReconnectMax
			break
		}
		delay *= 2
	}
	if delay > c.opts.ReconnectMax {
		delay = c.opts.ReconnectMax
	}
	jitter := 0.8 + rand.Float64()*0.4
	d := time.Duration(float64(delay) * jitter)
	if d <= 0 {
		return time.Millisecond
	}
	return d
}

func (c *Client) withRequestTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, c.opts.RequestTimeout)
}
