package state

import (
	"context"
	"database/sql"
	"fmt"
)

var schemaStatements = []string{
	`CREATE TABLE IF NOT EXISTS accounts (
		id TEXT PRIMARY KEY,
		provider TEXT NOT NULL,
		display_name TEXT NOT NULL,
		credential_key TEXT NOT NULL,
		status TEXT NOT NULL DEFAULT 'active',
		created_at_ns INTEGER NOT NULL,
		updated_at_ns INTEGER NOT NULL
	);`,
	`CREATE TABLE IF NOT EXISTS mappings (
		id TEXT PRIMARY KEY,
		account_id TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
		remote_drive_id TEXT NOT NULL DEFAULT '',
		remote_drive_type TEXT NOT NULL DEFAULT '',
		remote_root_id TEXT NOT NULL DEFAULT '',
		local_root TEXT NOT NULL,
		remote_root TEXT NOT NULL DEFAULT '',
		mode TEXT NOT NULL DEFAULT 'two_way',
		backup_delete_remote INTEGER NOT NULL DEFAULT 0,
		download_delete_local INTEGER NOT NULL DEFAULT 0,
		selective_default TEXT NOT NULL DEFAULT 'include',
		conflict_policy TEXT NOT NULL DEFAULT 'inherit',
		poll_interval_sec INTEGER NOT NULL DEFAULT 0,
		paused INTEGER NOT NULL DEFAULT 0,
		status TEXT NOT NULL DEFAULT 'idle',
		created_at_ns INTEGER NOT NULL,
		updated_at_ns INTEGER NOT NULL
	);`,
	`CREATE TABLE IF NOT EXISTS selective_rules (
		mapping_id TEXT NOT NULL REFERENCES mappings(id) ON DELETE CASCADE,
		rel_path TEXT NOT NULL,
		norm_key TEXT NOT NULL,
		rule TEXT NOT NULL,
		auto_sync_new_children INTEGER NOT NULL DEFAULT 0,
		PRIMARY KEY (mapping_id, rel_path)
	);`,
	`CREATE TABLE IF NOT EXISTS ignore_rules (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		scope TEXT NOT NULL,
		pattern TEXT NOT NULL,
		sort_order INTEGER NOT NULL DEFAULT 0
	);`,
	`CREATE INDEX IF NOT EXISTS idx_ignore_rules_scope ON ignore_rules(scope, sort_order, id);`,
	`CREATE TABLE IF NOT EXISTS ignore_options (
		scope TEXT PRIMARY KEY,
		respect_gitignore TEXT NOT NULL DEFAULT 'inherit',
		respect_syncignore TEXT NOT NULL DEFAULT 'inherit'
	);`,
	`CREATE TABLE IF NOT EXISTS entries (
		mapping_id TEXT NOT NULL REFERENCES mappings(id) ON DELETE CASCADE,
		rel_path TEXT NOT NULL,
		norm_key TEXT NOT NULL,
		kind TEXT NOT NULL,
		local_file_id TEXT NOT NULL DEFAULT '',
		remote_id TEXT NOT NULL DEFAULT '',
		size INTEGER NOT NULL DEFAULT 0,
		local_mtime_ns INTEGER NOT NULL DEFAULT 0,
		remote_mtime_ns INTEGER NOT NULL DEFAULT 0,
		content_hash TEXT NOT NULL DEFAULT '',
		remote_etag TEXT NOT NULL DEFAULT '',
		sync_state TEXT NOT NULL DEFAULT 'synced',
		updated_at_ns INTEGER NOT NULL,
		PRIMARY KEY (mapping_id, rel_path)
	);`,
	`CREATE INDEX IF NOT EXISTS idx_entries_norm_key ON entries(mapping_id, norm_key);`,
	`CREATE INDEX IF NOT EXISTS idx_entries_local_file_id ON entries(mapping_id, local_file_id);`,
	`CREATE INDEX IF NOT EXISTS idx_entries_remote_id ON entries(mapping_id, remote_id);`,
	`CREATE TABLE IF NOT EXISTS conflicts (
		id TEXT PRIMARY KEY,
		mapping_id TEXT NOT NULL REFERENCES mappings(id) ON DELETE CASCADE,
		rel_path TEXT NOT NULL,
		norm_key TEXT NOT NULL,
		kind TEXT NOT NULL,
		local_meta_json TEXT NOT NULL DEFAULT '{}',
		remote_meta_json TEXT NOT NULL DEFAULT '{}',
		status TEXT NOT NULL DEFAULT 'pending',
		resolution TEXT NOT NULL DEFAULT '',
		created_at_ns INTEGER NOT NULL,
		resolved_at_ns INTEGER NOT NULL DEFAULT 0
	);`,
	`CREATE INDEX IF NOT EXISTS idx_conflicts_mapping_status ON conflicts(mapping_id, status);`,
	`CREATE TABLE IF NOT EXISTS mapping_sync_state (
		mapping_id TEXT PRIMARY KEY REFERENCES mappings(id) ON DELETE CASCADE,
		last_mode TEXT NOT NULL DEFAULT '',
		last_success_at_ns INTEGER NOT NULL DEFAULT 0,
		consecutive_failures INTEGER NOT NULL DEFAULT 0,
		last_error TEXT NOT NULL DEFAULT '',
		updated_at_ns INTEGER NOT NULL
	);`,
	`CREATE TABLE IF NOT EXISTS activity_events (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		mapping_id TEXT NOT NULL DEFAULT '',
		rel_path TEXT NOT NULL DEFAULT '',
		kind TEXT NOT NULL,
		message TEXT NOT NULL,
		created_at_ns INTEGER NOT NULL
	);`,
	`CREATE INDEX IF NOT EXISTS idx_activity_created ON activity_events(created_at_ns DESC, id DESC);`,
	`CREATE INDEX IF NOT EXISTS idx_activity_mapping_created ON activity_events(mapping_id, created_at_ns DESC, id DESC);`,
	`CREATE TABLE IF NOT EXISTS settings (
		key TEXT PRIMARY KEY,
		value TEXT NOT NULL
	);`,
}

var requiredMappingColumns = []struct {
	name string
	ddl  string
}{
	{name: "remote_root_id", ddl: `ALTER TABLE mappings ADD COLUMN remote_root_id TEXT NOT NULL DEFAULT '';`},
	{name: "download_delete_local", ddl: `ALTER TABLE mappings ADD COLUMN download_delete_local INTEGER NOT NULL DEFAULT 0;`},
	{name: "selective_default", ddl: `ALTER TABLE mappings ADD COLUMN selective_default TEXT NOT NULL DEFAULT 'include';`},
}

func ensureMappingColumns(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, `PRAGMA table_info(mappings);`)
	if err != nil {
		return fmt.Errorf("inspect mappings schema: %w", err)
	}
	existing := make(map[string]bool)
	for rows.Next() {
		var cid, notnull, pk int
		var name, colType string
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &colType, &notnull, &dflt, &pk); err != nil {
			_ = rows.Close()
			return fmt.Errorf("scan mappings table_info: %w", err)
		}
		existing[name] = true
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("iterate mappings table_info: %w", err)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("close mappings table_info: %w", err)
	}

	for _, col := range requiredMappingColumns {
		if existing[col.name] {
			continue
		}
		if _, err := tx.ExecContext(ctx, col.ddl); err != nil {
			return fmt.Errorf("add mappings column %s: %w", col.name, err)
		}
	}
	return nil
}

func applySchema(ctx context.Context, s *Store) error {
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin schema tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	for _, stmt := range schemaStatements {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("apply schema DDL: %w", err)
		}
	}
	if err := ensureMappingColumns(ctx, tx); err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit schema tx: %w", err)
	}
	return nil
}
