//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"
)

func TestLegacyTrustReadsDormantWALStoreWithoutWritingSidecars(t *testing.T) {
	v := migrationFixture(t)
	d, err := sql.Open("sqlite3", v.database)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.Truncate(v.database, 0); err != nil {
		t.Fatal(err)
	}
	if _, err = d.Exec("PRAGMA journal_mode=WAL; CREATE TABLE public_fixture (n INTEGER); INSERT INTO public_fixture VALUES (1);"); err != nil {
		t.Fatal(err)
	}
	closeWriter := func() {
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
	}
	db, active, err := openLegacyTrustSnapshot(v.config.StateDir, v.fallback, v.device.User, v.device.FallbackDevice)
	if err != nil || active.dormant {
		t.Fatal("active WAL not detected", err)
	}
	var n int
	if err = db.QueryRow("SELECT n FROM public_fixture").Scan(&n); err != nil || n != 1 {
		t.Fatal("active WAL ignored or unreadable", err)
	}
	db.Close()
	closeWriter()
	if !absentFile(v.database+"-wal") || !absentFile(v.database+"-shm") {
		t.Fatal("fixture did not close its SQLite sidecars")
	}

	dir := filepath.Dir(v.database)
	if err = os.Chmod(dir, 0500); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(dir, 0700)
	db, idle, err := openLegacyTrustSnapshot(v.config.StateDir, v.fallback, v.device.User, v.device.FallbackDevice)
	if err != nil || !idle.dormant {
		t.Fatal("closed WAL not detected", err)
	}
	if err = db.QueryRow("SELECT n FROM public_fixture").Scan(&n); err != nil || n != 1 {
		t.Fatal("closed WAL database not readable without directory writes", err)
	}
	db.Close()
	same, err := inspectLegacyTrustSnapshot(v.config.StateDir, v.fallback, v.device.User, v.device.FallbackDevice)
	if err != nil || same != idle || !absentFile(v.database+"-wal") || !absentFile(v.database+"-shm") {
		t.Fatal("read-only check changed the store", err)
	}

	if err = os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	d, err = sql.Open("sqlite3", v.database)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = d.Exec("INSERT INTO public_fixture VALUES (2)"); err != nil {
		t.Fatal(err)
	}
	closeWriter()
	after, err := inspectLegacyTrustSnapshot(v.config.StateDir, v.fallback, v.device.User, v.device.FallbackDevice)
	if err != nil || idle == after {
		t.Fatal("accepted a dormant snapshot after the original store changed", err)
	}
}
