// Package testdb gives integration tests a freshly migrated Postgres database.
package testdb

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// New gives the calling test package its own database, named after
// LOOKOUT_TEST_DATABASE_URL's database plus the package directory, then wipes
// it and applies the Drizzle migrations. Go runs test packages in parallel, so
// a shared database would let one package wipe another's tables mid-test.
// The variable is deliberately separate from DATABASE_URL so a test can never
// wipe a development database by accident; the test is skipped when it is unset.
func New(t testing.TB) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("LOOKOUT_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("LOOKOUT_TEST_DATABASE_URL not set")
	}
	ctx := context.Background()

	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	_, callerFile, _, _ := runtime.Caller(1)
	packageDB := config.ConnConfig.Database + "_" + filepath.Base(filepath.Dir(callerFile))

	admin, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	_, err = admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{packageDB}.Sanitize())
	admin.Close(ctx)
	var pgErr *pgconn.PgError
	if err != nil && !(errors.As(err, &pgErr) && pgErr.Code == "42P04") { // duplicate_database
		t.Fatal(err)
	}

	config.ConnConfig.Database = packageDB
	db, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)

	if _, err := db.Exec(ctx, `DROP SCHEMA public CASCADE; CREATE SCHEMA public;`); err != nil {
		t.Fatal(err)
	}
	_, thisFile, _, _ := runtime.Caller(0)
	migrations, err := filepath.Glob(filepath.Join(filepath.Dir(thisFile), "..", "..", "web", "drizzle", "*.sql"))
	if err != nil || len(migrations) == 0 {
		t.Fatalf("no migrations found: %v", err)
	}
	sort.Strings(migrations)
	for _, path := range migrations {
		ddl, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, string(ddl)); err != nil {
			t.Fatalf("%s: %v", filepath.Base(path), err)
		}
	}
	return db
}
