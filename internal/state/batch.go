package state

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	"insync-alt/internal/pathutil"
)

const (
	defaultMaxBatch      = 1000
	defaultFlushInterval = 100 * time.Millisecond
)

type batchOpKind uint8

const (
	opUpsert batchOpKind = iota + 1
	opDelete
	opFlush
)

type batchReq struct {
	kind      batchOpKind
	entry     Entry
	mappingID string
	relPath   string
	flushCh   chan error
}

// BatchWriter coalesces entry upserts and deletes into single-writer SQLite transactions
// flushed every maxBatch operations, flushInterval tick, or explicit Flush call.
type BatchWriter struct {
	store         *Store
	maxBatch      int
	flushInterval time.Duration

	mu       sync.RWMutex
	closed   bool
	reqCh    chan batchReq
	doneCh   chan struct{}
	closeErr error
}

// NewBatchWriter starts a background writer goroutine bound to store.
func NewBatchWriter(store *Store, maxBatch int, flushInterval time.Duration) *BatchWriter {
	if store == nil {
		panic("state: NewBatchWriter requires non-nil Store")
	}
	if maxBatch <= 0 {
		maxBatch = defaultMaxBatch
	}
	if flushInterval <= 0 {
		flushInterval = defaultFlushInterval
	}
	bufSize := maxBatch * 2
	if bufSize < 1024 {
		bufSize = 1024
	}

	bw := &BatchWriter{
		store:         store,
		maxBatch:      maxBatch,
		flushInterval: flushInterval,
		reqCh:         make(chan batchReq, bufSize),
		doneCh:        make(chan struct{}),
	}
	go bw.run()
	return bw
}

// EnqueueUpsert normalizes and queues an entry upsert for batched persistence.
func (b *BatchWriter) EnqueueUpsert(ctx context.Context, e Entry) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := normalizeEntry(&e); err != nil {
		return err
	}
	return b.enqueue(ctx, batchReq{kind: opUpsert, entry: e})
}

// EnqueueDelete normalizes relPath and queues an entry deletion for batched persistence.
func (b *BatchWriter) EnqueueDelete(ctx context.Context, mappingID, relPath string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if mappingID == "" {
		return fmt.Errorf("%w: entry mapping_id cannot be empty", ErrInvalidArgument)
	}
	rel, err := pathutil.NormalizeRelPath(relPath)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidArgument, err)
	}
	return b.enqueue(ctx, batchReq{kind: opDelete, mappingID: mappingID, relPath: rel})
}

// Flush inserts a barrier onto the writer queue and blocks until all prior operations commit.
func (b *BatchWriter) Flush(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	flushCh := make(chan error, 1)
	if err := b.enqueue(ctx, batchReq{kind: opFlush, flushCh: flushCh}); err != nil {
		return err
	}
	select {
	case err := <-flushCh:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-b.doneCh:
		select {
		case err := <-flushCh:
			return err
		default:
			return ErrBatchWriterClosed
		}
	}
}

// Close stops accepting new operations, flushes all pending items, and waits for completion.
func (b *BatchWriter) Close() error {
	b.mu.Lock()
	if !b.closed {
		b.closed = true
		close(b.reqCh)
	}
	b.mu.Unlock()

	<-b.doneCh
	return b.closeErr
}

func (b *BatchWriter) enqueue(ctx context.Context, req batchReq) error {
	b.mu.RLock()
	defer b.mu.RUnlock()

	if b.closed {
		return ErrBatchWriterClosed
	}
	select {
	case b.reqCh <- req:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *BatchWriter) run() {
	defer close(b.doneCh)

	pending := make([]batchReq, 0, b.maxBatch)
	var timer *time.Timer
	var timerCh <-chan time.Time
	var stickyErr error

	stopTimer := func() {
		if timer != nil {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}
		timerCh = nil
	}

	armTimer := func() {
		if timer == nil {
			timer = time.NewTimer(b.flushInterval)
		} else {
			stopTimer()
			timer.Reset(b.flushInterval)
		}
		timerCh = timer.C
	}

	flushPending := func() error {
		stopTimer()
		if len(pending) == 0 {
			err := stickyErr
			stickyErr = nil
			return err
		}
		err := b.commitBatch(pending)
		clear(pending)
		pending = pending[:0]
		if err != nil {
			joined := errors.Join(stickyErr, err)
			stickyErr = nil
			return joined
		}
		err = stickyErr
		stickyErr = nil
		return err
	}

	defer func() {
		stopTimer()
	}()

	for {
		select {
		case req, ok := <-b.reqCh:
			if !ok {
				b.closeErr = flushPending()
				return
			}
			switch req.kind {
			case opFlush:
				req.flushCh <- flushPending()
			case opUpsert, opDelete:
				pending = append(pending, req)
				if len(pending) == 1 {
					armTimer()
				}
				if len(pending) >= b.maxBatch {
					if err := flushPending(); err != nil {
						stickyErr = err
					}
				}
			}

		case <-timerCh:
			timerCh = nil
			if err := flushPending(); err != nil {
				stickyErr = err
			}
		}
	}
}

func (b *BatchWriter) commitBatch(ops []batchReq) error {
	if len(ops) == 0 {
		return nil
	}

	tx, err := b.store.writer.BeginTx(context.Background(), nil)
	if err != nil {
		return fmt.Errorf("begin batch tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	var upsertStmt, deleteStmt *sql.Stmt
	defer func() {
		if upsertStmt != nil {
			_ = upsertStmt.Close()
		}
		if deleteStmt != nil {
			_ = deleteStmt.Close()
		}
	}()

	for _, op := range ops {
		switch op.kind {
		case opUpsert:
			if upsertStmt == nil {
				upsertStmt, err = tx.Prepare(entryUpsertSQL)
				if err != nil {
					return fmt.Errorf("prepare batch upsert: %w", err)
				}
			}
			if _, err := upsertStmt.Exec(entryUpsertArgs(op.entry)...); err != nil {
				return fmt.Errorf("exec batch upsert (%s): %w", op.entry.RelPath, err)
			}
		case opDelete:
			if deleteStmt == nil {
				deleteStmt, err = tx.Prepare(entryDeleteSQL)
				if err != nil {
					return fmt.Errorf("prepare batch delete: %w", err)
				}
			}
			if _, err := deleteStmt.Exec(op.mappingID, op.relPath); err != nil {
				return fmt.Errorf("exec batch delete (%s): %w", op.relPath, err)
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit batch tx (%d ops): %w", len(ops), err)
	}
	return nil
}
