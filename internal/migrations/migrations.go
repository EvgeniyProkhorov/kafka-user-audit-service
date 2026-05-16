package migrations

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// Run применяет все .sql миграции из указанной директории.
func Run(ctx context.Context, db *sql.DB, dir string) error {
	files, err := sqlFiles(dir)
	if err != nil {
		return fmt.Errorf("read migration files: %w", err)
	}

	for _, file := range files {
		if err := runFile(ctx, db, file); err != nil {
			return fmt.Errorf("run migration %s: %w", filepath.Base(file), err)
		}
	}

	return nil
}

// sqlFiles возвращает список .sql файлов из директории,
func sqlFiles(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read dir: %w", err)
	}

	files := make([]string, 0)

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}

		name := entry.Name()

		if !strings.HasSuffix(name, ".sql") {
			continue
		}

		files = append(files, filepath.Join(dir, name))
	}

	sort.Strings(files)

	return files, nil
}

// runFile читает один SQL-файл и выполняет его содержимое.
func runFile(ctx context.Context, db *sql.DB, path string) error {
	content, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read file: %w", err)
	}

	if _, err := db.ExecContext(ctx, string(content)); err != nil {
		return fmt.Errorf("exec sql: %w", err)
	}

	return nil
}
