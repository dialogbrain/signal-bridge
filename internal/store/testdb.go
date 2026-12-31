package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
)

// TestDB gives a test a migrated database of its own, dropped when it ends.
// TEST_DATABASE_URL (a postgres:// address whose role may create databases and
// roles) names the server.
func TestDB(t *testing.T) *DB {
	t.Helper()
	d, _ := TestDBAddress(t)
	return d
}

// TestDBAddress is TestDB for a test that needs the database's address too.
func TestDBAddress(t *testing.T) (*DB, string) {
	t.Helper()
	ctx, address := context.Background(), testDatabase(t)
	d, err := Open(ctx, address)
	if err != nil {
		t.Fatalf("open the test database: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if err := d.Migrate(ctx); err != nil {
		t.Fatalf("migrate the test database: %v", err)
	}
	return d, address
}

// TestLockTable lets nobody write to a table until unlock is called.
func TestLockTable(t *testing.T, d *DB, table string) (unlock func()) {
	t.Helper()
	return testLock(t, d, table, "SHARE")
}

// TestLockReads lets nobody read or write a table until unlock is called.
func TestLockReads(t *testing.T, d *DB, table string) (unlock func()) {
	t.Helper()
	return testLock(t, d, table, "ACCESS EXCLUSIVE")
}

func testLock(t *testing.T, d *DB, table, mode string) (unlock func()) {
	t.Helper()
	tx, err := d.db.RawDB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	if _, err := tx.Exec(`LOCK TABLE ` + table + ` IN ` + mode + ` MODE`); err != nil {
		t.Fatal(err)
	}
	return func() { _ = tx.Rollback() }
}

// TestExec runs one statement on a test database, for what DB has no method for.
func TestExec(t *testing.T, d *DB, statement string, args ...any) {
	t.Helper()
	if _, err := d.db.Exec(context.Background(), statement, args...); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
}

// TestWaitForLockWaiter returns once some session of the test database waits for a
// lock of this type: "advisory" (LockACI, Append), "relation" (a table) or
// "transactionid" (a row another transaction has written).
func TestWaitForLockWaiter(t *testing.T, d *DB, lockType string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		var waiting bool
		err := d.db.QueryRow(context.Background(), `
			SELECT EXISTS (SELECT 1 FROM pg_locks l JOIN pg_stat_activity a USING (pid)
			  WHERE NOT l.granted AND l.locktype = $1 AND a.datname = current_database())`,
			lockType).Scan(&waiting)
		if err != nil {
			t.Fatal(err)
		}
		if waiting {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("nothing waits for a %s lock", lockType)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// testDatabase creates an empty database and returns its address.
func testDatabase(t *testing.T) string {
	t.Helper()
	base := os.Getenv("TEST_DATABASE_URL")
	if base == "" {
		t.Fatal("TEST_DATABASE_URL is not set: these tests need a Postgres server")
	}
	u, err := url.Parse(base)
	if err != nil || !strings.HasPrefix(u.Scheme, "postgres") {
		t.Fatal("TEST_DATABASE_URL must be a postgres:// address")
	}
	name := testName("bridge_test_")
	testExec(t, base, `CREATE DATABASE `+name)
	t.Cleanup(func() { testExec(t, base, `DROP DATABASE `+name+` WITH (FORCE)`) })
	u.Path = "/" + name
	return u.String()
}

// testRole creates a role that owns the bridge's schema in the database at dsn
// and has no other right of creation there, and returns that role's address.
func testRole(t *testing.T, dsn string) string {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	name, password := testName("bridge_role_"), testName("")
	testExec(t, dsn, `CREATE ROLE `+name+` LOGIN PASSWORD '`+password+`'`)
	t.Cleanup(func() {
		testExec(t, dsn, `DROP OWNED BY `+name+` CASCADE`)
		testExec(t, dsn, `DROP ROLE `+name)
	})
	testExec(t, dsn, `CREATE SCHEMA `+Schema+` AUTHORIZATION `+name)
	u.User = url.UserPassword(name, password)
	return u.String()
}

func testName(prefix string) string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return prefix + hex.EncodeToString(b)
}

// testExec runs one statement on a connection of its own.
func testExec(t *testing.T, dsn, statement string) {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(context.Background(), statement); err != nil {
		t.Errorf("%s: %v", strings.Fields(statement)[0], err)
	}
}

// TestName is the name of a test database.
func TestName(t *testing.T, d *DB) (name string) {
	t.Helper()
	if err := d.db.QueryRow(context.Background(), `SELECT current_database()`).Scan(&name); err != nil {
		t.Fatal(err)
	}
	return name
}

// TestCount answers a query that returns one number.
func TestCount(t *testing.T, d *DB, query string, args ...any) int {
	t.Helper()
	var n int
	if err := d.db.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return n
}
