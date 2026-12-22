package db

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"
)

const (
	rollbackTimeout            = 5 * time.Second
	migrationAdvisoryLockSQL   = `SELECT pg_advisory_lock(hashtextextended('tomato:migrations', 0))`
	migrationAdvisoryUnlockSQL = `SELECT pg_advisory_unlock(hashtextextended('tomato:migrations', 0))`
	migrationSetTimeoutSQL     = `SET statement_timeout = '60s'`
	migrationResetTimeoutSQL   = `RESET statement_timeout`
)

// Migrate runs SQL files on pools.API and River's migrator on pools.River under
// one session-level advisory lock so concurrent cold starts do not race DDL.
// River uses Migrate (not deprecated MigrateTx) so each version keeps its own
// transaction while pools.API holds the lock.
func Migrate(ctx context.Context, pools *Pools, migrationsDir string) error {
	conn, err := pools.API.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire migration conn: %w", err)
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, migrationSetTimeoutSQL); err != nil {
		return fmt.Errorf("set migration statement_timeout: %w", err)
	}
	defer resetMigrationTimeout(ctx, conn)

	if _, err := conn.Exec(ctx, migrationAdvisoryLockSQL); err != nil {
		return fmt.Errorf("acquire migration advisory lock: %w", err)
	}
	defer releaseMigrationLock(ctx, conn)

	if err := applySQLMigrations(ctx, conn, migrationsDir); err != nil {
		return err
	}

	migrator, err := rivermigrate.New(riverpgxv5.New(pools.River), nil)
	if err != nil {
		return fmt.Errorf("init river migrator: %w", err)
	}
	if _, err := migrator.Migrate(ctx, rivermigrate.DirectionUp, nil); err != nil {
		return fmt.Errorf("run river migrations: %w", err)
	}
	return nil
}

func resetMigrationTimeout(ctx context.Context, conn *pgxpool.Conn) {
	if conn.Conn().IsClosed() {
		return
	}
	resetCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
	defer cancel()
	if _, err := conn.Exec(resetCtx, migrationResetTimeoutSQL); err != nil {
		_ = conn.Conn().Close(resetCtx)
	}
}

func releaseMigrationLock(ctx context.Context, conn *pgxpool.Conn) {
	unlockCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
	defer cancel()
	if _, err := conn.Exec(unlockCtx, migrationAdvisoryUnlockSQL); err != nil {
		_ = conn.Conn().Close(unlockCtx)
	}
}

func applySQLMigrations(ctx context.Context, conn *pgxpool.Conn, migrationsDir string) error {
	entries, err := os.ReadDir(migrationsDir)
	if err != nil {
		return fmt.Errorf("read migrations dir %q: %w", migrationsDir, err)
	}

	root, err := os.OpenRoot(migrationsDir)
	if err != nil {
		return fmt.Errorf("open migrations root %q: %w", migrationsDir, err)
	}
	defer func() {
		_ = root.Close()
	}()

	var files []string
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".sql") {
			files = append(files, entry.Name())
		}
	}
	sort.Strings(files)

	for _, name := range files {
		content, err := root.ReadFile(name)
		if err != nil {
			return fmt.Errorf("read migration %s: %w", name, err)
		}
		if _, err := conn.Exec(ctx, string(content)); err != nil {
			return fmt.Errorf("exec migration %s: %w", name, err)
		}
	}
	return nil
}

func FindMigrationsDir() string {
	candidates := []string{
		"migrations",
		filepath.Join("..", "migrations"),
		filepath.Join("..", "..", "migrations"),
		filepath.Join("..", "..", "..", "migrations"),
	}
	for _, c := range candidates {
		if info, err := os.Stat(c); err == nil && info.IsDir() {
			return c
		}
	}
	return "migrations"
}
