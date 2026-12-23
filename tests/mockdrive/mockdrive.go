package mockdrive

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"

	"insync-alt/internal/backend"
	"insync-alt/internal/pathutil"
)

const streamChunkSize = 32 * 1024

var _ backend.RemoteStore = (*MockDrive)(nil)

type faultKey struct {
	op   string
	path string
}

type storedEntry struct {
	meta backend.RemoteEntry
	data []byte
}

type watcher struct {
	ch     chan backend.ChangeEvent
	notify chan struct{}
	mu     sync.Mutex
	queue  []backend.ChangeEvent
	closed bool
}

func newWatcher() *watcher {
	return &watcher{
		ch:     make(chan backend.ChangeEvent, 64),
		notify: make(chan struct{}, 1),
	}
}

func (w *watcher) push(ev backend.ChangeEvent) {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	w.queue = append(w.queue, ev)
	w.mu.Unlock()

	select {
	case w.notify <- struct{}{}:
	default:
	}
}

func (w *watcher) popBatch() ([]backend.ChangeEvent, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil, false
	}
	if len(w.queue) == 0 {
		return nil, true
	}
	batch := w.queue
	w.queue = nil
	return batch, true
}

func (w *watcher) close() {
	w.mu.Lock()
	if !w.closed {
		w.closed = true
		w.queue = nil
		close(w.ch)
	}
	w.mu.Unlock()
}

// MockDrive is a deterministic, thread-safe in-memory implementation of backend.RemoteStore.
type MockDrive struct {
	caps backend.Capabilities

	mu            sync.RWMutex
	entries       map[string]*storedEntry
	errors        map[faultKey]error
	latencies     map[string]time.Duration
	watchers      map[uint64]*watcher
	nextID        uint64
	nextRev       uint64
	nextWatcherID uint64
}

// New constructs an empty MockDrive configured with the given provider capabilities.
func New(caps backend.Capabilities) *MockDrive {
	return &MockDrive{
		caps:      caps,
		entries:   make(map[string]*storedEntry),
		errors:    make(map[faultKey]error),
		latencies: make(map[string]time.Duration),
		watchers:  make(map[uint64]*watcher),
	}
}

// Capabilities returns the configured RemoteStore capabilities.
func (m *MockDrive) Capabilities() backend.Capabilities {
	return m.caps
}

// InjectError configures op (e.g. "upload", "download", "stat", "list", "move", "mkdir", "delete")
// for relPath (or "*" for any path) to return err until ClearError is called.
func (m *MockDrive) InjectError(op, relPath string, err error) {
	normOp := strings.ToLower(strings.TrimSpace(op))
	keyPath := m.normalizeFaultPath(relPath)

	m.mu.Lock()
	defer m.mu.Unlock()
	if err == nil {
		delete(m.errors, faultKey{op: normOp, path: keyPath})
		return
	}
	m.errors[faultKey{op: normOp, path: keyPath}] = err
}

// ClearError removes a previously injected error for (op, relPath), or all errors when both are empty.
func (m *MockDrive) ClearError(op, relPath string) {
	normOp := strings.ToLower(strings.TrimSpace(op))
	m.mu.Lock()
	defer m.mu.Unlock()
	if normOp == "" && relPath == "" {
		clear(m.errors)
		return
	}
	keyPath := m.normalizeFaultPath(relPath)
	delete(m.errors, faultKey{op: normOp, path: keyPath})
}

// SetLatency configures an artificial per-operation delay for op (or "*" for all operations).
func (m *MockDrive) SetLatency(op string, d time.Duration) {
	normOp := strings.ToLower(strings.TrimSpace(op))
	m.mu.Lock()
	defer m.mu.Unlock()
	if d <= 0 {
		delete(m.latencies, normOp)
		return
	}
	m.latencies[normOp] = d
}

// List recursively returns all entries under remoteRelRoot sorted deterministically by RelPath.
func (m *MockDrive) List(ctx context.Context, remoteRelRoot string) ([]backend.RemoteEntry, error) {
	relRoot, rootKey, isRoot, err := m.normalizeListRoot(remoteRelRoot)
	if err != nil {
		return nil, err
	}
	if err := m.waitAndCheckFault(ctx, "list", rootKey); err != nil {
		return nil, err
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	if !isRoot {
		rootEntry, ok := m.entries[rootKey]
		if !ok {
			return nil, backend.ErrNotFound
		}
		if !rootEntry.meta.IsDir {
			return nil, fmt.Errorf("mockdrive: %q is not a directory", relRoot)
		}
	}

	prefix := rootKey + "/"
	out := make([]backend.RemoteEntry, 0, len(m.entries))
	for k, entry := range m.entries {
		if isRoot || strings.HasPrefix(k, prefix) {
			out = append(out, entry.meta)
		}
	}
	sortEntries(out)
	return out, nil
}

// Stat returns metadata for a single remote path or backend.ErrNotFound if missing.
func (m *MockDrive) Stat(ctx context.Context, remoteRelPath string) (backend.RemoteEntry, error) {
	_, key, err := m.normalizePath(remoteRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	if err := m.waitAndCheckFault(ctx, "stat", key); err != nil {
		return backend.RemoteEntry{}, err
	}

	m.mu.RLock()
	defer m.mu.RUnlock()
	entry, ok := m.entries[key]
	if !ok {
		return backend.RemoteEntry{}, backend.ErrNotFound
	}
	return entry.meta, nil
}

// Upload reads the stream from r, stores the file, and returns its updated RemoteEntry.
func (m *MockDrive) Upload(ctx context.Context, remoteRelPath string, r io.Reader, size int64, modTime time.Time, progress backend.ProgressFunc) (backend.RemoteEntry, error) {
	relPath, key, err := m.normalizePath(remoteRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	if err := m.waitAndCheckFault(ctx, "upload", key); err != nil {
		return backend.RemoteEntry{}, err
	}
	if r == nil {
		return backend.RemoteEntry{}, errors.New("mockdrive: upload reader cannot be nil")
	}

	data, err := readWithProgress(ctx, r, size, progress)
	if err != nil {
		return backend.RemoteEntry{}, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	return m.putFileLocked(relPath, key, data, modTime)
}

// Download streams the stored file bytes to w and invokes progress as bytes are written.
func (m *MockDrive) Download(ctx context.Context, remoteRelPath string, w io.Writer, progress backend.ProgressFunc) (backend.RemoteEntry, error) {
	relPath, key, err := m.normalizePath(remoteRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	if err := m.waitAndCheckFault(ctx, "download", key); err != nil {
		return backend.RemoteEntry{}, err
	}
	if w == nil {
		return backend.RemoteEntry{}, errors.New("mockdrive: download writer cannot be nil")
	}

	m.mu.RLock()
	entry, ok := m.entries[key]
	if !ok {
		m.mu.RUnlock()
		return backend.RemoteEntry{}, backend.ErrNotFound
	}
	if entry.meta.IsDir {
		m.mu.RUnlock()
		return backend.RemoteEntry{}, fmt.Errorf("mockdrive: cannot download directory %q", relPath)
	}
	meta := entry.meta
	data := bytes.Clone(entry.data)
	m.mu.RUnlock()

	if err := writeWithProgress(ctx, w, data, progress); err != nil {
		return backend.RemoteEntry{}, err
	}
	return meta, nil
}

// Move renames or relocates a file or directory while preserving its RemoteID.
func (m *MockDrive) Move(ctx context.Context, fromRelPath, toRelPath string) (backend.RemoteEntry, error) {
	fromRel, fromKey, err := m.normalizePath(fromRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	toRel, toKey, err := m.normalizePath(toRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	if err := m.waitAndCheckFault(ctx, "move", fromKey, toKey); err != nil {
		return backend.RemoteEntry{}, err
	}
	if !m.caps.SupportsServerMove {
		return backend.RemoteEntry{}, errors.New("mockdrive: server move not supported")
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	return m.moveLocked(fromRel, fromKey, toRel, toKey)
}

// Mkdir ensures remoteRelPath and all missing parent directories exist.
func (m *MockDrive) Mkdir(ctx context.Context, remoteRelPath string) (backend.RemoteEntry, error) {
	relPath, key, err := m.normalizePath(remoteRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	if err := m.waitAndCheckFault(ctx, "mkdir", key); err != nil {
		return backend.RemoteEntry{}, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if existing, ok := m.entries[key]; ok {
		if !existing.meta.IsDir {
			return backend.RemoteEntry{}, fmt.Errorf("mockdrive: %q already exists as a file", relPath)
		}
		return existing.meta, nil
	}

	now := time.Now().UTC()
	if err := m.ensureParentsLocked(relPath, now); err != nil {
		return backend.RemoteEntry{}, err
	}
	return m.createDirLocked(relPath, key, now).meta, nil
}

// Delete removes remoteRelPath (and any descendants if it is a directory).
func (m *MockDrive) Delete(ctx context.Context, remoteRelPath string) error {
	_, key, err := m.normalizePath(remoteRelPath)
	if err != nil {
		return err
	}
	if err := m.waitAndCheckFault(ctx, "delete", key); err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	_, err = m.deleteLocked(key)
	return err
}

// WatchChanges subscribes to simulated remote ChangeEvents until ctx is canceled.
func (m *MockDrive) WatchChanges(ctx context.Context) (<-chan backend.ChangeEvent, error) {
	if !m.caps.SupportsChangeNotify {
		return nil, errors.New("mockdrive: change notifications not supported")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	w := newWatcher()
	m.mu.Lock()
	m.nextWatcherID++
	id := m.nextWatcherID
	m.watchers[id] = w
	m.mu.Unlock()

	go m.pumpWatcher(ctx, id, w)
	return w.ch, nil
}

// SimulateEdit creates or updates a remote file outside the RemoteStore API and pushes a ChangeEvent.
func (m *MockDrive) SimulateEdit(relPath string, data []byte, modTime time.Time) (backend.RemoteEntry, error) {
	normRel, key, err := m.normalizePath(relPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	entry, err := m.putFileLocked(normRel, key, bytes.Clone(data), modTime)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	m.emitChangeLocked(backend.ChangeEvent{RelPath: entry.RelPath, IsDir: false})
	return entry, nil
}

// SimulateRename moves a remote entry outside the RemoteStore API and pushes ChangeEvents for old and new paths.
func (m *MockDrive) SimulateRename(fromRelPath, toRelPath string) (backend.RemoteEntry, error) {
	fromRel, fromKey, err := m.normalizePath(fromRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	toRel, toKey, err := m.normalizePath(toRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	entry, err := m.moveLocked(fromRel, fromKey, toRel, toKey)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	m.emitChangeLocked(backend.ChangeEvent{RelPath: fromRel, IsDir: entry.IsDir})
	m.emitChangeLocked(backend.ChangeEvent{RelPath: entry.RelPath, IsDir: entry.IsDir})
	return entry, nil
}

// SimulateDelete deletes a remote entry outside the RemoteStore API and pushes a ChangeEvent.
func (m *MockDrive) SimulateDelete(relPath string) error {
	_, key, err := m.normalizePath(relPath)
	if err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	deleted, err := m.deleteLocked(key)
	if err != nil {
		return err
	}
	m.emitChangeLocked(backend.ChangeEvent{RelPath: deleted.RelPath, IsDir: deleted.IsDir})
	return nil
}

// SimulateCaseCollision creates two distinct case-colliding files on a CaseSensitive MockDrive.
func (m *MockDrive) SimulateCaseCollision(pathA, pathB string, dataA, dataB []byte) (backend.RemoteEntry, backend.RemoteEntry, error) {
	if !m.caps.CaseSensitive {
		return backend.RemoteEntry{}, backend.RemoteEntry{}, errors.New("mockdrive: case collision requires CaseSensitive=true")
	}
	relA, keyA, err := m.normalizePath(pathA)
	if err != nil {
		return backend.RemoteEntry{}, backend.RemoteEntry{}, err
	}
	relB, keyB, err := m.normalizePath(pathB)
	if err != nil {
		return backend.RemoteEntry{}, backend.RemoteEntry{}, err
	}
	if relA == relB {
		return backend.RemoteEntry{}, backend.RemoteEntry{}, fmt.Errorf("mockdrive: paths %q and %q are identical after normalization", pathA, pathB)
	}
	if pathutil.NormKey(relA) != pathutil.NormKey(relB) {
		return backend.RemoteEntry{}, backend.RemoteEntry{}, fmt.Errorf("mockdrive: paths %q and %q do not share a case-folded key", pathA, pathB)
	}

	now := time.Now().UTC()
	m.mu.Lock()
	defer m.mu.Unlock()

	entryA, err := m.putFileLocked(relA, keyA, bytes.Clone(dataA), now)
	if err != nil {
		return backend.RemoteEntry{}, backend.RemoteEntry{}, err
	}
	entryB, err := m.putFileLocked(relB, keyB, bytes.Clone(dataB), now)
	if err != nil {
		return backend.RemoteEntry{}, backend.RemoteEntry{}, err
	}
	m.emitChangeLocked(backend.ChangeEvent{RelPath: entryA.RelPath, IsDir: false})
	m.emitChangeLocked(backend.ChangeEvent{RelPath: entryB.RelPath, IsDir: false})
	return entryA, entryB, nil
}

// Snapshot returns a deterministic sorted copy of all RemoteEntry items currently stored.
func (m *MockDrive) Snapshot() []backend.RemoteEntry {
	m.mu.RLock()
	defer m.mu.RUnlock()

	out := make([]backend.RemoteEntry, 0, len(m.entries))
	for _, entry := range m.entries {
		out = append(out, entry.meta)
	}
	sortEntries(out)
	return out
}

func (m *MockDrive) pumpWatcher(ctx context.Context, id uint64, w *watcher) {
	defer func() {
		m.mu.Lock()
		delete(m.watchers, id)
		m.mu.Unlock()
		w.close()
	}()

	for {
		batch, ok := w.popBatch()
		if !ok {
			return
		}
		for _, ev := range batch {
			select {
			case w.ch <- ev:
			case <-ctx.Done():
				return
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-w.notify:
		}
	}
}

func (m *MockDrive) emitChangeLocked(ev backend.ChangeEvent) {
	for _, w := range m.watchers {
		w.push(ev)
	}
}

func (m *MockDrive) normalizePath(p string) (relPath, key string, err error) {
	relPath, err = pathutil.NormalizeRelPath(p)
	if err != nil {
		return "", "", err
	}
	return relPath, m.keyForNormalized(relPath), nil
}

func (m *MockDrive) normalizeListRoot(p string) (relPath, key string, isRoot bool, err error) {
	if p == "" || p == "." {
		return "", "", true, nil
	}
	relPath, key, err = m.normalizePath(p)
	return relPath, key, false, err
}

func (m *MockDrive) normalizeFaultPath(p string) string {
	if p == "" || p == "*" {
		return p
	}
	norm, err := pathutil.NormalizeRelPath(p)
	if err != nil {
		return p
	}
	return m.keyForNormalized(norm)
}

func (m *MockDrive) keyForNormalized(relPath string) string {
	if m.caps.CaseSensitive {
		return relPath
	}
	return pathutil.NormKey(relPath)
}

func (m *MockDrive) waitAndCheckFault(ctx context.Context, op string, keys ...string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	m.mu.RLock()
	delay := m.latencies[op]
	if delay == 0 {
		delay = m.latencies["*"]
	}
	m.mu.RUnlock()

	if delay > 0 {
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, k := range keys {
		if k == "" {
			continue
		}
		if err, ok := m.errors[faultKey{op: op, path: k}]; ok {
			return err
		}
	}
	if err, ok := m.errors[faultKey{op: op, path: "*"}]; ok {
		return err
	}
	if err, ok := m.errors[faultKey{op: op, path: ""}]; ok {
		return err
	}
	return nil
}

func (m *MockDrive) nextRemoteIDLocked() string {
	m.nextID++
	return fmt.Sprintf("remote-%d", m.nextID)
}

func (m *MockDrive) nextFileETagLocked(hashHex string) string {
	m.nextRev++
	if len(hashHex) >= 12 {
		return fmt.Sprintf("\"v%d-%s\"", m.nextRev, hashHex[:12])
	}
	return fmt.Sprintf("\"v%d\"", m.nextRev)
}

func (m *MockDrive) nextDirETagLocked() string {
	m.nextRev++
	return fmt.Sprintf("\"v%d-dir\"", m.nextRev)
}

func (m *MockDrive) ensureParentsLocked(relPath string, now time.Time) error {
	parts := strings.Split(relPath, "/")
	if len(parts) <= 1 {
		return nil
	}

	// Validate all parent components before mutating state.
	ancestors := make([]string, 0, len(parts)-1)
	for i := 1; i < len(parts); i++ {
		anc := strings.Join(parts[:i], "/")
		ancKey := m.keyForNormalized(anc)
		if existing, ok := m.entries[ancKey]; ok && !existing.meta.IsDir {
			return fmt.Errorf("mockdrive: parent path %q is a file", anc)
		}
		ancestors = append(ancestors, anc)
	}

	for _, anc := range ancestors {
		ancKey := m.keyForNormalized(anc)
		if _, ok := m.entries[ancKey]; !ok {
			m.createDirLocked(anc, ancKey, now)
		}
	}
	return nil
}

func (m *MockDrive) createDirLocked(relPath, key string, now time.Time) *storedEntry {
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	entry := &storedEntry{
		meta: backend.RemoteEntry{
			RelPath:  relPath,
			NormKey:  pathutil.NormKey(relPath),
			RemoteID: m.nextRemoteIDLocked(),
			IsDir:    true,
			ModTime:  now,
			ETag:     m.nextDirETagLocked(),
		},
	}
	m.entries[key] = entry
	return entry
}

func (m *MockDrive) putFileLocked(relPath, key string, data []byte, modTime time.Time) (backend.RemoteEntry, error) {
	if modTime.IsZero() {
		modTime = time.Now().UTC()
	} else {
		modTime = modTime.UTC()
	}

	var remoteID string
	if existing, ok := m.entries[key]; ok {
		if existing.meta.IsDir {
			return backend.RemoteEntry{}, fmt.Errorf("mockdrive: %q is a directory", relPath)
		}
		remoteID = existing.meta.RemoteID
	}

	if err := m.ensureParentsLocked(relPath, modTime); err != nil {
		return backend.RemoteEntry{}, err
	}
	if remoteID == "" {
		remoteID = m.nextRemoteIDLocked()
	}

	var contentHash string
	if m.caps.SupportsHash {
		sum := sha256.Sum256(data)
		contentHash = hex.EncodeToString(sum[:])
	}

	entry := &storedEntry{
		meta: backend.RemoteEntry{
			RelPath:     relPath,
			NormKey:     pathutil.NormKey(relPath),
			RemoteID:    remoteID,
			IsDir:       false,
			Size:        int64(len(data)),
			ModTime:     modTime,
			ContentHash: contentHash,
			ETag:        m.nextFileETagLocked(contentHash),
		},
		data: data,
	}
	m.entries[key] = entry
	return entry.meta, nil
}

func (m *MockDrive) moveLocked(fromRel, fromKey, toRel, toKey string) (backend.RemoteEntry, error) {
	src, ok := m.entries[fromKey]
	if !ok {
		return backend.RemoteEntry{}, backend.ErrNotFound
	}
	if src.meta.IsDir && strings.HasPrefix(toKey, fromKey+"/") {
		return backend.RemoteEntry{}, fmt.Errorf("mockdrive: cannot move directory %q into its own descendant %q", fromRel, toRel)
	}
	if toKey != fromKey {
		if _, exists := m.entries[toKey]; exists {
			return backend.RemoteEntry{}, fmt.Errorf("mockdrive: destination %q already exists", toRel)
		}
	}
	if err := m.ensureParentsLocked(toRel, src.meta.ModTime); err != nil {
		return backend.RemoteEntry{}, err
	}

	oldDepth := strings.Count(fromRel, "/") + 1
	oldKeyPrefix := fromKey + "/"

	if src.meta.IsDir {
		type movedChild struct {
			oldKey string
			newKey string
			entry  *storedEntry
		}
		children := make([]movedChild, 0)
		for k, e := range m.entries {
			if strings.HasPrefix(k, oldKeyPrefix) {
				parts := strings.Split(e.meta.RelPath, "/")
				suffix := strings.Join(parts[oldDepth:], "/")
				newChildRel := toRel + "/" + suffix
				newChildKey := m.keyForNormalized(newChildRel)
				e.meta.RelPath = newChildRel
				e.meta.NormKey = pathutil.NormKey(newChildRel)
				if e.meta.IsDir {
					e.meta.ETag = m.nextDirETagLocked()
				} else {
					e.meta.ETag = m.nextFileETagLocked(e.meta.ContentHash)
				}
				children = append(children, movedChild{oldKey: k, newKey: newChildKey, entry: e})
			}
		}
		for _, c := range children {
			delete(m.entries, c.oldKey)
		}
		for _, c := range children {
			m.entries[c.newKey] = c.entry
		}
	}

	delete(m.entries, fromKey)
	src.meta.RelPath = toRel
	src.meta.NormKey = pathutil.NormKey(toRel)
	if src.meta.IsDir {
		src.meta.ETag = m.nextDirETagLocked()
	} else {
		src.meta.ETag = m.nextFileETagLocked(src.meta.ContentHash)
	}
	m.entries[toKey] = src
	return src.meta, nil
}

func (m *MockDrive) deleteLocked(key string) (backend.RemoteEntry, error) {
	entry, ok := m.entries[key]
	if !ok {
		return backend.RemoteEntry{}, backend.ErrNotFound
	}
	deleted := entry.meta
	delete(m.entries, key)
	if entry.meta.IsDir {
		prefix := key + "/"
		for k := range m.entries {
			if strings.HasPrefix(k, prefix) {
				delete(m.entries, k)
			}
		}
	}
	return deleted, nil
}

func readWithProgress(ctx context.Context, r io.Reader, size int64, progress backend.ProgressFunc) ([]byte, error) {
	var out bytes.Buffer
	if size > 0 {
		out.Grow(int(size))
	}
	buf := make([]byte, streamChunkSize)
	var written int64

	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		n, readErr := r.Read(buf)
		if n > 0 {
			out.Write(buf[:n])
			written += int64(n)
			if progress != nil && size >= 0 {
				progress(written, size)
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return nil, readErr
		}
	}
	if progress != nil {
		if written == 0 || size < 0 {
			total := size
			if total < 0 {
				total = written
			}
			progress(written, total)
		}
	}
	return out.Bytes(), nil
}

func writeWithProgress(ctx context.Context, w io.Writer, data []byte, progress backend.ProgressFunc) error {
	total := int64(len(data))
	if total == 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		if progress != nil {
			progress(0, 0)
		}
		return nil
	}

	var written int64
	for len(data) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		chunk := data
		if len(chunk) > streamChunkSize {
			chunk = chunk[:streamChunkSize]
		}
		n, err := w.Write(chunk)
		if n > 0 {
			written += int64(n)
			if progress != nil {
				progress(written, total)
			}
		}
		if err != nil {
			return err
		}
		if n != len(chunk) {
			return io.ErrShortWrite
		}
		data = data[len(chunk):]
	}
	return nil
}

func sortEntries(entries []backend.RemoteEntry) {
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].RelPath != entries[j].RelPath {
			return entries[i].RelPath < entries[j].RelPath
		}
		return entries[i].RemoteID < entries[j].RemoteID
	})
}
