package state

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/google/uuid"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"

	"insync-alt/internal/pathutil"
)

const entryUpsertSQL = `
INSERT INTO entries (
	mapping_id, rel_path, norm_key, kind, local_file_id, remote_id,
	size, local_mtime_ns, remote_mtime_ns, content_hash, remote_etag,
	sync_state, updated_at_ns
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(mapping_id, rel_path) DO UPDATE SET
	norm_key = excluded.norm_key,
	kind = excluded.kind,
	local_file_id = excluded.local_file_id,
	remote_id = excluded.remote_id,
	size = excluded.size,
	local_mtime_ns = excluded.local_mtime_ns,
	remote_mtime_ns = excluded.remote_mtime_ns,
	content_hash = excluded.content_hash,
	remote_etag = excluded.remote_etag,
	sync_state = excluded.sync_state,
	updated_at_ns = excluded.updated_at_ns;`

const entryDeleteSQL = `DELETE FROM entries WHERE mapping_id = ? AND rel_path = ?;`

var errCorruptDatabase = errors.New("state: sqlite quick_check failed")

type rowScanner interface {
	Scan(dest ...any) error
}

func isInMemoryDSN(dbPath string) bool {
	lower := strings.ToLower(strings.TrimSpace(dbPath))
	if lower == ":memory:" || strings.HasPrefix(lower, "file::memory:") {
		return true
	}
	if strings.HasPrefix(lower, "file:") {
		if _, rawQuery, ok := strings.Cut(lower, "?"); ok {
			if q, err := url.ParseQuery(rawQuery); err == nil && q.Get("mode") == "memory" {
				return true
			}
		}
	}
	return false
}

// Open initializes the SQLite WAL store at dbPath, verifying integrity and recovering
// corrupt databases by moving them to <dbPath>.corrupt.<timestamp> before rebuilding.
func Open(ctx context.Context, dbPath string) (*OpenResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(dbPath) == "" {
		return nil, fmt.Errorf("%w: dbPath cannot be empty", ErrInvalidArgument)
	}
	if isInMemoryDSN(dbPath) {
		return nil, fmt.Errorf("%w: in-memory SQLite databases are not supported", ErrInvalidArgument)
	}

	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		return nil, fmt.Errorf("create state dir: %w", err)
	}
	existed := false
	if _, err := os.Stat(dbPath); err == nil {
		existed = true
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("stat dbPath: %w", err)
	}

	openAndInit := func() (*Store, error) {
		writer, err := openPool(dbPath, 1, false)
		if err != nil {
			return nil, err
		}
		s := &Store{writer: writer, dbPath: dbPath}

		if err := checkIntegrity(ctx, writer); err != nil {
			_ = writer.Close()
			return nil, err
		}
		if err := applySchema(ctx, s); err != nil {
			_ = writer.Close()
			return nil, err
		}

		reader, err := openPool(dbPath, 4, true)
		if err != nil {
			_ = writer.Close()
			return nil, err
		}
		if err := reader.PingContext(ctx); err != nil {
			_ = reader.Close()
			_ = writer.Close()
			return nil, err
		}
		s.reader = reader
		return s, nil
	}

	store, err := openAndInit()
	if err == nil {
		return &OpenResult{Store: store}, nil
	}

	if !existed || !isCorruptionErr(err) {
		return nil, err
	}

	backupPath, backupErr := backupCorruptDatabase(dbPath)
	if backupErr != nil {
		return nil, fmt.Errorf("corrupt db recovery failed (%v): %w", err, backupErr)
	}

	rebuilt, err := openAndInit()
	if err != nil {
		return nil, fmt.Errorf("rebuild db after corruption recovery: %w", err)
	}

	return &OpenResult{
		Store:                   rebuilt,
		RecoveredFromCorruption: true,
		BackupPath:              backupPath,
	}, nil
}

func buildDSN(dbPath string, readOnly bool) (string, error) {
	q := url.Values{}
	q.Set("_busy_timeout", "5000")
	q.Add("_pragma", "cache_size=-32000")
	q.Add("_pragma", "temp_store=MEMORY")
	q.Set("_foreign_keys", "on")
	q.Set("_journal_mode", "WAL")
	q.Set("_synchronous", "NORMAL")
	if readOnly {
		q.Set("_query_only", "on")
	} else {
		q.Set("_txlock", "immediate")
	}
	encoded := q.Encode()

	if strings.HasPrefix(dbPath, "file:") {
		sep := "?"
		if strings.ContainsRune(dbPath, '?') {
			sep = "&"
		}
		return dbPath + sep + encoded, nil
	}
	if strings.ContainsRune(dbPath, '?') {
		return "", fmt.Errorf("%w: dbPath cannot contain '?'", ErrInvalidArgument)
	}
	return dbPath + "?" + encoded, nil
}

func openPool(dbPath string, maxOpen int, readOnly bool) (*sql.DB, error) {
	dsn, err := buildDSN(dbPath, readOnly)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(maxOpen)
	db.SetMaxIdleConns(maxOpen)
	return db, nil
}

func checkIntegrity(ctx context.Context, db *sql.DB) error {
	rows, err := db.QueryContext(ctx, "PRAGMA quick_check;")
	if err != nil {
		return err
	}
	defer rows.Close()

	var count int
	for rows.Next() {
		var result string
		if err := rows.Scan(&result); err != nil {
			return err
		}
		count++
		if result != "ok" {
			return fmt.Errorf("%w: %s", errCorruptDatabase, result)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if count == 0 {
		return fmt.Errorf("%w: empty quick_check result", errCorruptDatabase)
	}
	return nil
}

func isCorruptionErr(err error) bool {
	if errors.Is(err, errCorruptDatabase) {
		return true
	}
	var sqlErr *sqlite.Error
	if errors.As(err, &sqlErr) {
		primary := sqlErr.Code() & 0xff
		return primary == sqlite3.SQLITE_CORRUPT ||
			primary == sqlite3.SQLITE_NOTADB ||
			primary == sqlite3.SQLITE_FORMAT
	}
	return false
}

func backupCorruptDatabase(dbPath string) (string, error) {
	ts := time.Now().UTC().Format("20060102T150405.000000000Z")
	base := fmt.Sprintf("%s.corrupt.%s", dbPath, ts)
	backupPath := base
	for i := 2; ; i++ {
		if _, err := os.Stat(backupPath); os.IsNotExist(err) {
			break
		}
		backupPath = fmt.Sprintf("%s_%d", base, i)
	}

	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		sidecar := dbPath + suffix
		if _, err := os.Stat(sidecar); err == nil {
			if err := os.Rename(sidecar, backupPath+suffix); err != nil && !os.IsNotExist(err) {
				return "", fmt.Errorf("rename corrupt sidecar %q: %w", sidecar, err)
			}
		}
	}
	if err := os.Rename(dbPath, backupPath); err != nil {
		return "", fmt.Errorf("rename corrupt db %q -> %q: %w", dbPath, backupPath, err)
	}
	return backupPath, nil
}

// Close closes both the writer and reader connection pools.
func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	var errs []error
	if s.reader != nil {
		errs = append(errs, s.reader.Close())
	}
	if s.writer != nil {
		errs = append(errs, s.writer.Close())
	}
	return errors.Join(errs...)
}

// WriterDB returns the underlying single-connection writer pool.
func (s *Store) WriterDB() *sql.DB { return s.writer }

// ReaderDB returns the underlying read-only connection pool.
func (s *Store) ReaderDB() *sql.DB { return s.reader }

func toUnixNano(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UTC().UnixNano()
}

func fromUnixNano(ns int64) time.Time {
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns).UTC()
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// CreateAccount inserts a new remote account record.
func (s *Store) CreateAccount(ctx context.Context, a Account) (Account, error) {
	if strings.TrimSpace(a.Provider) == "" {
		return Account{}, fmt.Errorf("%w: account provider cannot be empty", ErrInvalidArgument)
	}
	if strings.TrimSpace(a.CredentialKey) == "" {
		return Account{}, fmt.Errorf("%w: credential_key cannot be empty", ErrInvalidArgument)
	}
	if a.ID == "" {
		a.ID = uuid.NewString()
	}
	if a.Status == "" {
		a.Status = "active"
	}
	now := time.Now().UTC()
	if a.CreatedAt.IsZero() {
		a.CreatedAt = now
	}
	if a.UpdatedAt.IsZero() {
		a.UpdatedAt = a.CreatedAt
	}

	_, err := s.writer.ExecContext(ctx, `
		INSERT INTO accounts (id, provider, display_name, credential_key, status, created_at_ns, updated_at_ns)
		VALUES (?, ?, ?, ?, ?, ?, ?);`,
		a.ID, a.Provider, a.DisplayName, a.CredentialKey, a.Status, toUnixNano(a.CreatedAt), toUnixNano(a.UpdatedAt),
	)
	if err != nil {
		return Account{}, err
	}
	return a, nil
}

const accountSelectColumns = `
	id, provider, display_name, credential_key, status, created_at_ns, updated_at_ns`

func scanAccount(sc rowScanner) (Account, error) {
	var a Account
	var createdNS, updatedNS int64
	if err := sc.Scan(&a.ID, &a.Provider, &a.DisplayName, &a.CredentialKey, &a.Status, &createdNS, &updatedNS); err != nil {
		return Account{}, err
	}
	a.CreatedAt = fromUnixNano(createdNS)
	a.UpdatedAt = fromUnixNano(updatedNS)
	return a, nil
}

// GetAccount returns an account by ID or ErrNotFound.
func (s *Store) GetAccount(ctx context.Context, id string) (Account, error) {
	row := s.reader.QueryRowContext(ctx, `SELECT`+accountSelectColumns+` FROM accounts WHERE id = ?;`, id)
	a, err := scanAccount(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Account{}, ErrNotFound
	}
	return a, err
}

// UpdateAccount updates mutable account fields while preserving provider and created_at.
func (s *Store) UpdateAccount(ctx context.Context, a Account) (Account, error) {
	if strings.TrimSpace(a.ID) == "" {
		return Account{}, fmt.Errorf("%w: account id cannot be empty", ErrInvalidArgument)
	}
	if strings.TrimSpace(a.CredentialKey) == "" {
		return Account{}, fmt.Errorf("%w: credential_key cannot be empty", ErrInvalidArgument)
	}
	if a.Status == "" {
		a.Status = "active"
	}

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return Account{}, err
	}
	defer func() { _ = tx.Rollback() }()

	var provider string
	var createdNS int64
	if err := tx.QueryRowContext(ctx, `SELECT provider, created_at_ns FROM accounts WHERE id = ?;`, a.ID).Scan(&provider, &createdNS); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Account{}, ErrNotFound
		}
		return Account{}, err
	}
	a.Provider = provider
	a.CreatedAt = fromUnixNano(createdNS)
	a.UpdatedAt = time.Now().UTC()

	_, err = tx.ExecContext(ctx, `
		UPDATE accounts SET
			display_name = ?,
			credential_key = ?,
			status = ?,
			updated_at_ns = ?
		WHERE id = ?;`,
		a.DisplayName, a.CredentialKey, a.Status, toUnixNano(a.UpdatedAt), a.ID,
	)
	if err != nil {
		return Account{}, err
	}
	if err := tx.Commit(); err != nil {
		return Account{}, err
	}
	return a, nil
}

// ListAccounts returns all configured accounts ordered by creation time and ID.
func (s *Store) ListAccounts(ctx context.Context) ([]Account, error) {
	rows, err := s.reader.QueryContext(ctx, `SELECT`+accountSelectColumns+` FROM accounts ORDER BY created_at_ns ASC, id ASC;`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Account
	for rows.Next() {
		a, err := scanAccount(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// DeleteAccount deletes an account and cascades to its mappings and snapshot data.
func (s *Store) DeleteAccount(ctx context.Context, id string) error {
	if id == "" {
		return fmt.Errorf("%w: account id cannot be empty", ErrInvalidArgument)
	}
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `
		DELETE FROM ignore_rules
		WHERE scope IN (SELECT id FROM mappings WHERE account_id = ?);`, id); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM ignore_options
		WHERE scope IN (SELECT id FROM mappings WHERE account_id = ?);`, id); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM accounts WHERE id = ?;`, id); err != nil {
		return err
	}
	return tx.Commit()
}

func validateAndNormalizeMapping(m *Mapping, requireID bool) error {
	if requireID && m.ID == "" {
		return fmt.Errorf("%w: mapping id cannot be empty", ErrInvalidArgument)
	}
	if !requireID && m.ID == "" {
		m.ID = uuid.NewString()
	}
	if strings.TrimSpace(m.AccountID) == "" {
		return fmt.Errorf("%w: mapping account_id cannot be empty", ErrInvalidArgument)
	}
	if strings.TrimSpace(m.LocalRoot) == "" {
		return fmt.Errorf("%w: mapping local_root cannot be empty", ErrInvalidArgument)
	}
	if m.Mode == "" {
		m.Mode = ModeTwoWay
	}
	if m.Mode != ModeTwoWay && m.Mode != ModeBackup && m.Mode != ModeDownload {
		return fmt.Errorf("%w: unsupported mode %q", ErrInvalidArgument, m.Mode)
	}
	if m.SelectiveDefault == "" {
		m.SelectiveDefault = SelectiveDefaultInclude
	}
	if m.SelectiveDefault != SelectiveDefaultInclude && m.SelectiveDefault != SelectiveDefaultExclude {
		return fmt.Errorf("%w: unsupported selective_default %q", ErrInvalidArgument, m.SelectiveDefault)
	}
	if m.ConflictPolicy == "" {
		m.ConflictPolicy = PolicyInherit
	}
	if m.ConflictPolicy != PolicyInherit && m.ConflictPolicy != PolicyQueue && m.ConflictPolicy != PolicyAutoRename {
		return fmt.Errorf("%w: unsupported conflict_policy %q", ErrInvalidArgument, m.ConflictPolicy)
	}
	if m.Status == "" {
		m.Status = StatusIdle
	}
	return nil
}

func checkMappingOverlapTx(ctx context.Context, tx *sql.Tx, selfID, localRoot string) error {
	rows, err := tx.QueryContext(ctx, `SELECT id, local_root FROM mappings;`)
	if err != nil {
		return err
	}
	defer rows.Close()

	caseInsensitive := runtime.GOOS == "windows"
	for rows.Next() {
		var existingID, existingRoot string
		if err := rows.Scan(&existingID, &existingRoot); err != nil {
			return err
		}
		if existingID == selfID {
			continue
		}
		if pathutil.PathsOverlap(localRoot, existingRoot, caseInsensitive) {
			return fmt.Errorf("%w: %q overlaps existing mapping %q (%q)", ErrPathOverlap, localRoot, existingID, existingRoot)
		}
	}
	return rows.Err()
}

// CreateMapping creates a mapping after enforcing non-overlapping local_root paths.
func (s *Store) CreateMapping(ctx context.Context, m Mapping) (Mapping, error) {
	return s.CreateMappingWithRules(ctx, m, nil)
}

// CreateMappingWithRules creates a mapping and its initial selective sync rules atomically.
func (s *Store) CreateMappingWithRules(ctx context.Context, m Mapping, rules []SelectiveRule) (Mapping, error) {
	if err := validateAndNormalizeMapping(&m, false); err != nil {
		return Mapping{}, err
	}
	normalizedRules, err := normalizeSelectiveRules(m.ID, rules)
	if err != nil {
		return Mapping{}, err
	}
	now := time.Now().UTC()
	if m.CreatedAt.IsZero() {
		m.CreatedAt = now
	}
	if m.UpdatedAt.IsZero() {
		m.UpdatedAt = m.CreatedAt
	}

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return Mapping{}, err
	}
	defer func() { _ = tx.Rollback() }()

	if err := checkMappingOverlapTx(ctx, tx, m.ID, m.LocalRoot); err != nil {
		return Mapping{}, err
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO mappings (
			id, account_id, remote_drive_id, remote_drive_type, remote_root_id,
			local_root, remote_root, mode, backup_delete_remote, download_delete_local,
			selective_default, conflict_policy, poll_interval_sec, paused, status,
			created_at_ns, updated_at_ns
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);`,
		m.ID, m.AccountID, m.RemoteDriveID, m.RemoteDriveType, m.RemoteRootID,
		m.LocalRoot, m.RemoteRoot, m.Mode, boolToInt(m.BackupDeleteRemote), boolToInt(m.DownloadDeleteLocal),
		m.SelectiveDefault, m.ConflictPolicy, m.PollIntervalSec, boolToInt(m.Paused), m.Status,
		toUnixNano(m.CreatedAt), toUnixNano(m.UpdatedAt),
	)
	if err != nil {
		return Mapping{}, err
	}
	if len(normalizedRules) > 0 {
		if err := replaceSelectiveRulesTx(ctx, tx, m.ID, normalizedRules); err != nil {
			return Mapping{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return Mapping{}, err
	}
	return m, nil
}

// UpdateMapping updates an existing mapping while preserving created_at and enforcing non-overlap.
func (s *Store) UpdateMapping(ctx context.Context, m Mapping) (Mapping, error) {
	return s.UpdateMappingWithRules(ctx, m, nil)
}

// UpdateMappingWithRules updates an existing mapping while preserving created_at, enforcing
// non-overlap, and replacing selective sync rules atomically when rules is non-nil.
func (s *Store) UpdateMappingWithRules(ctx context.Context, m Mapping, rules *[]SelectiveRule) (Mapping, error) {
	if err := validateAndNormalizeMapping(&m, true); err != nil {
		return Mapping{}, err
	}
	var normalizedRules []SelectiveRule
	if rules != nil {
		var err error
		normalizedRules, err = normalizeSelectiveRules(m.ID, *rules)
		if err != nil {
			return Mapping{}, err
		}
	}

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return Mapping{}, err
	}
	defer func() { _ = tx.Rollback() }()

	var createdNS int64
	if err := tx.QueryRowContext(ctx, `SELECT created_at_ns FROM mappings WHERE id = ?;`, m.ID).Scan(&createdNS); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Mapping{}, ErrNotFound
		}
		return Mapping{}, err
	}
	m.CreatedAt = fromUnixNano(createdNS)
	m.UpdatedAt = time.Now().UTC()

	if err := checkMappingOverlapTx(ctx, tx, m.ID, m.LocalRoot); err != nil {
		return Mapping{}, err
	}

	_, err = tx.ExecContext(ctx, `
		UPDATE mappings SET
			account_id = ?,
			remote_drive_id = ?,
			remote_drive_type = ?,
			remote_root_id = ?,
			local_root = ?,
			remote_root = ?,
			mode = ?,
			backup_delete_remote = ?,
			download_delete_local = ?,
			selective_default = ?,
			conflict_policy = ?,
			poll_interval_sec = ?,
			paused = ?,
			status = ?,
			updated_at_ns = ?
		WHERE id = ?;`,
		m.AccountID, m.RemoteDriveID, m.RemoteDriveType, m.RemoteRootID,
		m.LocalRoot, m.RemoteRoot, m.Mode, boolToInt(m.BackupDeleteRemote), boolToInt(m.DownloadDeleteLocal),
		m.SelectiveDefault, m.ConflictPolicy, m.PollIntervalSec, boolToInt(m.Paused), m.Status,
		toUnixNano(m.UpdatedAt), m.ID,
	)
	if err != nil {
		return Mapping{}, err
	}
	if rules != nil {
		if err := replaceSelectiveRulesTx(ctx, tx, m.ID, normalizedRules); err != nil {
			return Mapping{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return Mapping{}, err
	}
	return m, nil
}

// UpdateMappingStatus updates only the runtime status column for mappingID without clobbering
// other configuration columns such as conflict_policy or paused.
func (s *Store) UpdateMappingStatus(ctx context.Context, mappingID, status string) error {
	if strings.TrimSpace(mappingID) == "" {
		return fmt.Errorf("%w: mapping_id cannot be empty", ErrInvalidArgument)
	}
	if strings.TrimSpace(status) == "" {
		return fmt.Errorf("%w: mapping status cannot be empty", ErrInvalidArgument)
	}
	res, err := s.writer.ExecContext(ctx, `
		UPDATE mappings SET status = ?, updated_at_ns = ? WHERE id = ?;`,
		status, toUnixNano(time.Now().UTC()), mappingID,
	)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// SetMappingPaused updates only the paused and status columns for mappingID.
func (s *Store) SetMappingPaused(ctx context.Context, mappingID string, paused bool, status string) error {
	if strings.TrimSpace(mappingID) == "" {
		return fmt.Errorf("%w: mapping_id cannot be empty", ErrInvalidArgument)
	}
	if strings.TrimSpace(status) == "" {
		return fmt.Errorf("%w: mapping status cannot be empty", ErrInvalidArgument)
	}
	res, err := s.writer.ExecContext(ctx, `
		UPDATE mappings SET paused = ?, status = ?, updated_at_ns = ? WHERE id = ?;`,
		boolToInt(paused), status, toUnixNano(time.Now().UTC()), mappingID,
	)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// ResetMappingState removes persisted 3-way snapshot entries, conflicts, and sync metadata
// for mappingID in a single transaction while preserving the mapping configuration and rules.
func (s *Store) ResetMappingState(ctx context.Context, mappingID string) error {
	if strings.TrimSpace(mappingID) == "" {
		return fmt.Errorf("%w: mapping_id cannot be empty", ErrInvalidArgument)
	}
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `DELETE FROM entries WHERE mapping_id = ?;`, mappingID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM conflicts WHERE mapping_id = ?;`, mappingID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM mapping_sync_state WHERE mapping_id = ?;`, mappingID); err != nil {
		return err
	}
	return tx.Commit()
}

func scanMapping(sc rowScanner) (Mapping, error) {
	var m Mapping
	var backupDel, downloadDel, paused int
	var createdNS, updatedNS int64
	err := sc.Scan(
		&m.ID, &m.AccountID, &m.RemoteDriveID, &m.RemoteDriveType, &m.RemoteRootID,
		&m.LocalRoot, &m.RemoteRoot, &m.Mode, &backupDel, &downloadDel,
		&m.SelectiveDefault, &m.ConflictPolicy, &m.PollIntervalSec, &paused, &m.Status,
		&createdNS, &updatedNS,
	)
	if err != nil {
		return Mapping{}, err
	}
	m.BackupDeleteRemote = backupDel != 0
	m.DownloadDeleteLocal = downloadDel != 0
	m.Paused = paused != 0
	m.CreatedAt = fromUnixNano(createdNS)
	m.UpdatedAt = fromUnixNano(updatedNS)
	return m, nil
}

const mappingSelectColumns = `
	id, account_id, remote_drive_id, remote_drive_type, remote_root_id,
	local_root, remote_root, mode, backup_delete_remote, download_delete_local,
	selective_default, conflict_policy, poll_interval_sec, paused, status,
	created_at_ns, updated_at_ns`

// GetMapping returns a mapping by ID or ErrNotFound.
func (s *Store) GetMapping(ctx context.Context, id string) (Mapping, error) {
	row := s.reader.QueryRowContext(ctx, `SELECT`+mappingSelectColumns+` FROM mappings WHERE id = ?;`, id)
	m, err := scanMapping(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Mapping{}, ErrNotFound
	}
	return m, err
}

// ListMappings returns all mappings ordered by creation time and ID.
func (s *Store) ListMappings(ctx context.Context) ([]Mapping, error) {
	rows, err := s.reader.QueryContext(ctx, `SELECT`+mappingSelectColumns+` FROM mappings ORDER BY created_at_ns ASC, id ASC;`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Mapping
	for rows.Next() {
		m, err := scanMapping(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// DeleteMapping removes a mapping, its mapping-scoped ignore rules, and cascaded snapshot state.
func (s *Store) DeleteMapping(ctx context.Context, id string) error {
	if id == "" {
		return fmt.Errorf("%w: mapping id cannot be empty", ErrInvalidArgument)
	}
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `DELETE FROM ignore_rules WHERE scope = ?;`, id); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM ignore_options WHERE scope = ?;`, id); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM mappings WHERE id = ?;`, id); err != nil {
		return err
	}
	return tx.Commit()
}

func normalizeSelectiveRules(mappingID string, rules []SelectiveRule) ([]SelectiveRule, error) {
	if strings.TrimSpace(mappingID) == "" {
		return nil, fmt.Errorf("%w: mapping_id cannot be empty", ErrInvalidArgument)
	}
	normalized := make([]SelectiveRule, len(rules))
	for i, r := range rules {
		rel, err := pathutil.NormalizeRelPath(r.RelPath)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidArgument, err)
		}
		if r.Rule != SelectiveInclude && r.Rule != SelectiveExclude {
			return nil, fmt.Errorf("%w: unsupported selective rule %q", ErrInvalidArgument, r.Rule)
		}
		r.MappingID = mappingID
		r.RelPath = rel
		r.NormKey = pathutil.NormKey(rel)
		normalized[i] = r
	}
	return normalized, nil
}

func replaceSelectiveRulesTx(ctx context.Context, tx *sql.Tx, mappingID string, rules []SelectiveRule) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM selective_rules WHERE mapping_id = ?;`, mappingID); err != nil {
		return err
	}
	if len(rules) == 0 {
		return nil
	}
	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO selective_rules (mapping_id, rel_path, norm_key, rule, auto_sync_new_children)
		VALUES (?, ?, ?, ?, ?);`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, r := range rules {
		if _, err := stmt.ExecContext(ctx, r.MappingID, r.RelPath, r.NormKey, r.Rule, boolToInt(r.AutoSyncNewChildren)); err != nil {
			return err
		}
	}
	return nil
}

// SetSelectiveRules replaces all selective sync rules for mappingID atomically.
func (s *Store) SetSelectiveRules(ctx context.Context, mappingID string, rules []SelectiveRule) error {
	normalized, err := normalizeSelectiveRules(mappingID, rules)
	if err != nil {
		return err
	}

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if err := replaceSelectiveRulesTx(ctx, tx, mappingID, normalized); err != nil {
		return err
	}
	return tx.Commit()
}

// ListSelectiveRules returns selective sync rules for mappingID sorted by rel_path.
func (s *Store) ListSelectiveRules(ctx context.Context, mappingID string) ([]SelectiveRule, error) {
	rows, err := s.reader.QueryContext(ctx, `
		SELECT mapping_id, rel_path, norm_key, rule, auto_sync_new_children
		FROM selective_rules
		WHERE mapping_id = ?
		ORDER BY rel_path ASC;`, mappingID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []SelectiveRule
	for rows.Next() {
		var r SelectiveRule
		var auto int
		if err := rows.Scan(&r.MappingID, &r.RelPath, &r.NormKey, &r.Rule, &auto); err != nil {
			return nil, err
		}
		r.AutoSyncNewChildren = auto != 0
		out = append(out, r)
	}
	return out, rows.Err()
}

// SetIgnoreRules replaces all ignore rules for the given scope ("global" or mappingID).
func (s *Store) SetIgnoreRules(ctx context.Context, scope string, rules []IgnoreRule) error {
	if strings.TrimSpace(scope) == "" {
		scope = ScopeGlobal
	}

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if err := replaceIgnoreRulesTx(ctx, tx, scope, rules); err != nil {
		return err
	}
	return tx.Commit()
}

func replaceIgnoreRulesTx(ctx context.Context, tx *sql.Tx, scope string, rules []IgnoreRule) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM ignore_rules WHERE scope = ?;`, scope); err != nil {
		return err
	}
	if len(rules) == 0 {
		return nil
	}
	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO ignore_rules (scope, pattern, sort_order)
		VALUES (?, ?, ?);`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	allZeroOrder := true
	for _, r := range rules {
		if r.SortOrder != 0 {
			allZeroOrder = false
			break
		}
	}
	for i, r := range rules {
		order := r.SortOrder
		if allZeroOrder {
			order = i
		}
		if _, err := stmt.ExecContext(ctx, scope, r.Pattern, order); err != nil {
			return err
		}
	}
	return nil
}

func defaultIgnoreOptionValue(scope string) string {
	if scope == ScopeGlobal {
		return IgnoreOptionDisabled
	}
	return IgnoreOptionInherit
}

func normalizeAndValidateIgnoreOptionField(scope, field, raw string) (string, error) {
	val := strings.ToLower(strings.TrimSpace(raw))
	if val == "" {
		return defaultIgnoreOptionValue(scope), nil
	}
	switch val {
	case IgnoreOptionEnabled, IgnoreOptionDisabled:
		return val, nil
	case IgnoreOptionInherit:
		if scope == ScopeGlobal {
			return "", fmt.Errorf("%w: global ignore option %s cannot be %q", ErrInvalidArgument, field, IgnoreOptionInherit)
		}
		return val, nil
	default:
		return "", fmt.Errorf("%w: invalid ignore option %s value %q", ErrInvalidArgument, field, raw)
	}
}

func normalizeAndValidateIgnoreOptions(opts *IgnoreOptions) error {
	scope := strings.TrimSpace(opts.Scope)
	if scope == "" {
		scope = ScopeGlobal
	}
	opts.Scope = scope

	gi, err := normalizeAndValidateIgnoreOptionField(scope, "respect_gitignore", opts.RespectGitignore)
	if err != nil {
		return err
	}
	si, err := normalizeAndValidateIgnoreOptionField(scope, "respect_syncignore", opts.RespectSyncignore)
	if err != nil {
		return err
	}
	opts.RespectGitignore = gi
	opts.RespectSyncignore = si
	return nil
}

func upsertIgnoreOptionsTx(ctx context.Context, tx *sql.Tx, opts IgnoreOptions) error {
	_, err := tx.ExecContext(ctx, `
		INSERT INTO ignore_options (scope, respect_gitignore, respect_syncignore)
		VALUES (?, ?, ?)
		ON CONFLICT(scope) DO UPDATE SET
			respect_gitignore = excluded.respect_gitignore,
			respect_syncignore = excluded.respect_syncignore;`,
		opts.Scope, opts.RespectGitignore, opts.RespectSyncignore,
	)
	return err
}

// GetIgnoreOptions returns the stored ignore options for scope ("global" or mappingID),
// falling back to defaults when no row exists.
func (s *Store) GetIgnoreOptions(ctx context.Context, scope string) (IgnoreOptions, error) {
	scope = strings.TrimSpace(scope)
	if scope == "" {
		scope = ScopeGlobal
	}
	def := defaultIgnoreOptionValue(scope)
	opts := IgnoreOptions{
		Scope:             scope,
		RespectGitignore:  def,
		RespectSyncignore: def,
	}
	var gi, si string
	err := s.reader.QueryRowContext(ctx, `
		SELECT respect_gitignore, respect_syncignore
		FROM ignore_options
		WHERE scope = ?;`, scope).Scan(&gi, &si)
	if errors.Is(err, sql.ErrNoRows) {
		return opts, nil
	}
	if err != nil {
		return IgnoreOptions{}, err
	}
	opts.RespectGitignore = gi
	opts.RespectSyncignore = si
	if err := normalizeAndValidateIgnoreOptions(&opts); err != nil {
		return IgnoreOptions{}, err
	}
	return opts, nil
}

// SetIgnoreOptions validates and persists ignore options for scope.
func (s *Store) SetIgnoreOptions(ctx context.Context, opts IgnoreOptions) error {
	if err := normalizeAndValidateIgnoreOptions(&opts); err != nil {
		return err
	}
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if err := upsertIgnoreOptionsTx(ctx, tx, opts); err != nil {
		return err
	}
	return tx.Commit()
}

// SetIgnoreConfig atomically updates ignore options and optionally replaces ignore rules for scope.
func (s *Store) SetIgnoreConfig(ctx context.Context, scope string, rules []IgnoreRule, updateRules bool, opts IgnoreOptions) error {
	scope = strings.TrimSpace(scope)
	if scope == "" {
		scope = ScopeGlobal
	}
	opts.Scope = scope
	if err := normalizeAndValidateIgnoreOptions(&opts); err != nil {
		return err
	}

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if updateRules {
		if err := replaceIgnoreRulesTx(ctx, tx, scope, rules); err != nil {
			return err
		}
	}
	if err := upsertIgnoreOptionsTx(ctx, tx, opts); err != nil {
		return err
	}
	return tx.Commit()
}

// ResolveIgnoreOptions resolves effective boolean ignore options for mappingID by combining
// global defaults with mapping-level overrides.
func (s *Store) ResolveIgnoreOptions(ctx context.Context, mappingID string) (respectGitignore, respectSyncignore bool, err error) {
	globalOpts, err := s.GetIgnoreOptions(ctx, ScopeGlobal)
	if err != nil {
		return false, false, err
	}
	respectGitignore = globalOpts.RespectGitignore == IgnoreOptionEnabled
	respectSyncignore = globalOpts.RespectSyncignore == IgnoreOptionEnabled

	mappingID = strings.TrimSpace(mappingID)
	if mappingID == "" || mappingID == ScopeGlobal {
		return respectGitignore, respectSyncignore, nil
	}

	mapOpts, err := s.GetIgnoreOptions(ctx, mappingID)
	if err != nil {
		return false, false, err
	}
	switch mapOpts.RespectGitignore {
	case IgnoreOptionEnabled:
		respectGitignore = true
	case IgnoreOptionDisabled:
		respectGitignore = false
	}
	switch mapOpts.RespectSyncignore {
	case IgnoreOptionEnabled:
		respectSyncignore = true
	case IgnoreOptionDisabled:
		respectSyncignore = false
	}
	return respectGitignore, respectSyncignore, nil
}

// ListIgnoreRules returns ignore rules for scope in order.
func (s *Store) ListIgnoreRules(ctx context.Context, scope string) ([]IgnoreRule, error) {
	if strings.TrimSpace(scope) == "" {
		scope = ScopeGlobal
	}
	rows, err := s.reader.QueryContext(ctx, `
		SELECT id, scope, pattern, sort_order
		FROM ignore_rules
		WHERE scope = ?
		ORDER BY sort_order ASC, id ASC;`, scope)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []IgnoreRule
	for rows.Next() {
		var r IgnoreRule
		if err := rows.Scan(&r.ID, &r.Scope, &r.Pattern, &r.SortOrder); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func normalizeEntry(e *Entry) error {
	if e.MappingID == "" {
		return fmt.Errorf("%w: entry mapping_id cannot be empty", ErrInvalidArgument)
	}
	rel, err := pathutil.NormalizeRelPath(e.RelPath)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidArgument, err)
	}
	if e.Kind == "" {
		e.Kind = EntryKindFile
	}
	if e.Kind != EntryKindFile && e.Kind != EntryKindDir {
		return fmt.Errorf("%w: unsupported entry kind %q", ErrInvalidArgument, e.Kind)
	}
	if e.SyncState == "" {
		e.SyncState = "synced"
	}
	if e.UpdatedAt.IsZero() {
		e.UpdatedAt = time.Now().UTC()
	}
	e.RelPath = rel
	e.NormKey = pathutil.NormKey(rel)
	return nil
}

func entryUpsertArgs(e Entry) []any {
	return []any{
		e.MappingID, e.RelPath, e.NormKey, e.Kind, e.LocalFileID, e.RemoteID,
		e.Size, e.LocalMtimeNS, e.RemoteMtimeNS, e.ContentHash, e.RemoteETag,
		e.SyncState, toUnixNano(e.UpdatedAt),
	}
}

// UpsertEntry inserts or updates a single snapshot entry.
func (s *Store) UpsertEntry(ctx context.Context, e Entry) error {
	if err := normalizeEntry(&e); err != nil {
		return err
	}
	_, err := s.writer.ExecContext(ctx, entryUpsertSQL, entryUpsertArgs(e)...)
	return err
}

// DeleteEntry removes a snapshot entry (idempotent if not present).
func (s *Store) DeleteEntry(ctx context.Context, mappingID, relPath string) error {
	if mappingID == "" {
		return fmt.Errorf("%w: entry mapping_id cannot be empty", ErrInvalidArgument)
	}
	rel, err := pathutil.NormalizeRelPath(relPath)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidArgument, err)
	}
	_, err = s.writer.ExecContext(ctx, entryDeleteSQL, mappingID, rel)
	return err
}

const entrySelectColumns = `
	mapping_id, rel_path, norm_key, kind, local_file_id, remote_id,
	size, local_mtime_ns, remote_mtime_ns, content_hash, remote_etag,
	sync_state, updated_at_ns`

func scanEntry(sc rowScanner) (Entry, error) {
	var e Entry
	var updatedNS int64
	err := sc.Scan(
		&e.MappingID, &e.RelPath, &e.NormKey, &e.Kind, &e.LocalFileID, &e.RemoteID,
		&e.Size, &e.LocalMtimeNS, &e.RemoteMtimeNS, &e.ContentHash, &e.RemoteETag,
		&e.SyncState, &updatedNS,
	)
	if err != nil {
		return Entry{}, err
	}
	e.UpdatedAt = fromUnixNano(updatedNS)
	return e, nil
}

// GetEntry returns a snapshot entry by normalized (mappingID, relPath) or ErrNotFound.
func (s *Store) GetEntry(ctx context.Context, mappingID, relPath string) (Entry, error) {
	rel, err := pathutil.NormalizeRelPath(relPath)
	if err != nil {
		return Entry{}, fmt.Errorf("%w: %v", ErrInvalidArgument, err)
	}
	row := s.reader.QueryRowContext(ctx, `SELECT`+entrySelectColumns+` FROM entries WHERE mapping_id = ? AND rel_path = ?;`, mappingID, rel)
	e, err := scanEntry(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Entry{}, ErrNotFound
	}
	return e, err
}

// ListEntries returns all snapshot entries for mappingID sorted by rel_path.
func (s *Store) ListEntries(ctx context.Context, mappingID string) ([]Entry, error) {
	rows, err := s.reader.QueryContext(ctx, `SELECT`+entrySelectColumns+` FROM entries WHERE mapping_id = ? ORDER BY rel_path ASC;`, mappingID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Entry
	for rows.Next() {
		e, err := scanEntry(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// CreateConflict inserts a new conflict record.
func (s *Store) CreateConflict(ctx context.Context, c Conflict) (Conflict, error) {
	if c.MappingID == "" {
		return Conflict{}, fmt.Errorf("%w: conflict mapping_id cannot be empty", ErrInvalidArgument)
	}
	rel, err := pathutil.NormalizeRelPath(c.RelPath)
	if err != nil {
		return Conflict{}, fmt.Errorf("%w: %v", ErrInvalidArgument, err)
	}
	if strings.TrimSpace(c.Kind) == "" {
		return Conflict{}, fmt.Errorf("%w: conflict kind cannot be empty", ErrInvalidArgument)
	}
	if c.ID == "" {
		c.ID = uuid.NewString()
	}
	c.RelPath = rel
	c.NormKey = pathutil.NormKey(rel)
	if c.LocalMetaJSON == "" {
		c.LocalMetaJSON = "{}"
	}
	if c.RemoteMetaJSON == "" {
		c.RemoteMetaJSON = "{}"
	}
	if c.Status == "" {
		c.Status = ConflictPending
	}
	if c.CreatedAt.IsZero() {
		c.CreatedAt = time.Now().UTC()
	}

	_, err = s.writer.ExecContext(ctx, `
		INSERT INTO conflicts (
			id, mapping_id, rel_path, norm_key, kind,
			local_meta_json, remote_meta_json, status, resolution,
			created_at_ns, resolved_at_ns
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);`,
		c.ID, c.MappingID, c.RelPath, c.NormKey, c.Kind,
		c.LocalMetaJSON, c.RemoteMetaJSON, c.Status, c.Resolution,
		toUnixNano(c.CreatedAt), toUnixNano(c.ResolvedAt),
	)
	if err != nil {
		return Conflict{}, err
	}
	return c, nil
}

const conflictSelectColumns = `
	id, mapping_id, rel_path, norm_key, kind,
	local_meta_json, remote_meta_json, status, resolution,
	created_at_ns, resolved_at_ns`

func scanConflict(sc rowScanner) (Conflict, error) {
	var c Conflict
	var createdNS, resolvedNS int64
	err := sc.Scan(
		&c.ID, &c.MappingID, &c.RelPath, &c.NormKey, &c.Kind,
		&c.LocalMetaJSON, &c.RemoteMetaJSON, &c.Status, &c.Resolution,
		&createdNS, &resolvedNS,
	)
	if err != nil {
		return Conflict{}, err
	}
	c.CreatedAt = fromUnixNano(createdNS)
	c.ResolvedAt = fromUnixNano(resolvedNS)
	return c, nil
}

// GetConflict returns a conflict by ID or ErrNotFound.
func (s *Store) GetConflict(ctx context.Context, id string) (Conflict, error) {
	row := s.reader.QueryRowContext(ctx, `SELECT`+conflictSelectColumns+` FROM conflicts WHERE id = ?;`, id)
	c, err := scanConflict(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Conflict{}, ErrNotFound
	}
	return c, err
}

// ListConflicts returns conflicts optionally filtered by mappingID and status.
func (s *Store) ListConflicts(ctx context.Context, mappingID, status string) ([]Conflict, error) {
	var clauses []string
	var args []any
	if mappingID != "" {
		clauses = append(clauses, "mapping_id = ?")
		args = append(args, mappingID)
	}
	if status != "" {
		clauses = append(clauses, "status = ?")
		args = append(args, status)
	}

	query := `SELECT` + conflictSelectColumns + ` FROM conflicts`
	if len(clauses) > 0 {
		query += ` WHERE ` + strings.Join(clauses, ` AND `)
	}
	query += ` ORDER BY created_at_ns ASC, id ASC;`

	rows, err := s.reader.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Conflict
	for rows.Next() {
		c, err := scanConflict(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// ResolveConflictRecord marks a conflict record as resolved with the chosen resolution.
func (s *Store) ResolveConflictRecord(ctx context.Context, id, resolution string) error {
	if id == "" {
		return fmt.Errorf("%w: conflict id cannot be empty", ErrInvalidArgument)
	}
	res, err := s.writer.ExecContext(ctx, `
		UPDATE conflicts
		SET status = ?, resolution = ?, resolved_at_ns = ?
		WHERE id = ?;`,
		ConflictResolved, resolution, toUnixNano(time.Now().UTC()), id,
	)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// UpsertMappingSyncState persists the reconciliation state for a mapping.
func (s *Store) UpsertMappingSyncState(ctx context.Context, st MappingSyncState) error {
	if st.MappingID == "" {
		return fmt.Errorf("%w: mapping_id cannot be empty", ErrInvalidArgument)
	}
	if st.UpdatedAt.IsZero() {
		st.UpdatedAt = time.Now().UTC()
	}
	_, err := s.writer.ExecContext(ctx, `
		INSERT INTO mapping_sync_state (
			mapping_id, last_mode, last_success_at_ns, consecutive_failures, last_error, updated_at_ns
		) VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(mapping_id) DO UPDATE SET
			last_mode = excluded.last_mode,
			last_success_at_ns = excluded.last_success_at_ns,
			consecutive_failures = excluded.consecutive_failures,
			last_error = excluded.last_error,
			updated_at_ns = excluded.updated_at_ns;`,
		st.MappingID, st.LastMode, toUnixNano(st.LastSuccessAt), st.ConsecutiveFailures, st.LastError, toUnixNano(st.UpdatedAt),
	)
	return err
}

// GetMappingSyncState returns the persisted sync state for mappingID or ErrNotFound.
func (s *Store) GetMappingSyncState(ctx context.Context, mappingID string) (MappingSyncState, error) {
	var st MappingSyncState
	var lastSuccessNS, updatedNS int64
	err := s.reader.QueryRowContext(ctx, `
		SELECT mapping_id, last_mode, last_success_at_ns, consecutive_failures, last_error, updated_at_ns
		FROM mapping_sync_state
		WHERE mapping_id = ?;`, mappingID).Scan(
		&st.MappingID, &st.LastMode, &lastSuccessNS, &st.ConsecutiveFailures, &st.LastError, &updatedNS,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return MappingSyncState{}, ErrNotFound
	}
	if err != nil {
		return MappingSyncState{}, err
	}
	st.LastSuccessAt = fromUnixNano(lastSuccessNS)
	st.UpdatedAt = fromUnixNano(updatedNS)
	return st, nil
}

// AppendActivity appends an activity event to activity_events and returns it with its assigned ID.
func (s *Store) AppendActivity(ctx context.Context, ev ActivityEvent) (ActivityEvent, error) {
	if strings.TrimSpace(ev.Kind) == "" {
		return ActivityEvent{}, fmt.Errorf("%w: activity kind cannot be empty", ErrInvalidArgument)
	}
	if ev.RelPath != "" {
		rel, err := pathutil.NormalizeRelPath(ev.RelPath)
		if err != nil {
			return ActivityEvent{}, fmt.Errorf("%w: %v", ErrInvalidArgument, err)
		}
		ev.RelPath = rel
	}
	if ev.CreatedAt.IsZero() {
		ev.CreatedAt = time.Now().UTC()
	}
	res, err := s.writer.ExecContext(ctx, `
		INSERT INTO activity_events (mapping_id, rel_path, kind, message, created_at_ns)
		VALUES (?, ?, ?, ?, ?);`,
		ev.MappingID, ev.RelPath, ev.Kind, ev.Message, toUnixNano(ev.CreatedAt),
	)
	if err != nil {
		return ActivityEvent{}, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return ActivityEvent{}, err
	}
	ev.ID = id
	return ev, nil
}

// ListActivities returns activities ordered newest-first, optionally filtered by mappingID and limit.
func (s *Store) ListActivities(ctx context.Context, mappingID string, limit int) ([]ActivityEvent, error) {
	query := `SELECT id, mapping_id, rel_path, kind, message, created_at_ns FROM activity_events`
	var args []any
	if mappingID != "" {
		query += ` WHERE mapping_id = ?`
		args = append(args, mappingID)
	}
	query += ` ORDER BY created_at_ns DESC, id DESC`
	if limit > 0 {
		query += ` LIMIT ?`
		args = append(args, limit)
	}
	query += `;`

	rows, err := s.reader.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []ActivityEvent
	for rows.Next() {
		var ev ActivityEvent
		var createdNS int64
		if err := rows.Scan(&ev.ID, &ev.MappingID, &ev.RelPath, &ev.Kind, &ev.Message, &createdNS); err != nil {
			return nil, err
		}
		ev.CreatedAt = fromUnixNano(createdNS)
		out = append(out, ev)
	}
	return out, rows.Err()
}

// PruneActivities deletes activity rows older than maxAge and trims excess rows beyond maxRows.
func (s *Store) PruneActivities(ctx context.Context, maxRows int, maxAge time.Duration) error {
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if maxAge > 0 {
		cutoff := time.Now().UTC().Add(-maxAge).UnixNano()
		if _, err := tx.ExecContext(ctx, `DELETE FROM activity_events WHERE created_at_ns < ?;`, cutoff); err != nil {
			return err
		}
	}
	if maxRows >= 0 {
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM activity_events
			WHERE id NOT IN (
				SELECT id FROM activity_events
				ORDER BY created_at_ns DESC, id DESC
				LIMIT ?
			);`, maxRows); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// GetSetting retrieves a setting value by key, reporting whether it exists.
func (s *Store) GetSetting(ctx context.Context, key string) (string, bool, error) {
	if key == "" {
		return "", false, fmt.Errorf("%w: setting key cannot be empty", ErrInvalidArgument)
	}
	var value string
	err := s.reader.QueryRowContext(ctx, `SELECT value FROM settings WHERE key = ?;`, key).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return value, true, nil
}

// SetSetting creates or updates a key/value entry in settings.
func (s *Store) SetSetting(ctx context.Context, key, value string) error {
	if key == "" {
		return fmt.Errorf("%w: setting key cannot be empty", ErrInvalidArgument)
	}
	_, err := s.writer.ExecContext(ctx, `
		INSERT INTO settings (key, value) VALUES (?, ?)
		ON CONFLICT(key) DO UPDATE SET value = excluded.value;`,
		key, value,
	)
	return err
}
