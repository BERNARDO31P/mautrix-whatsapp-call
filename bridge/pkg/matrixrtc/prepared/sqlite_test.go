//go:build cgo

package prepared

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"

	_ "github.com/mattn/go-sqlite3"
	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/id"
)

func TestGoOlmPreparedIdentityReopensItsOwnSQLiteStore(t *testing.T) {
	ctx := context.Background()
	account, p, fresh := exampleAccount(t)
	path := filepath.Join(t.TempDir(), "candidate-go-crypto.sqlite")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	key := []byte("synthetic-store-key")
	open := func(accountID string, key []byte, upgrade bool) (*sql.DB, *crypto.SQLCryptoStore) {
		raw, err := sql.Open("sqlite3", path+"?_busy_timeout=5000")
		if err != nil {
			t.Fatal(err)
		}
		db, err := dbutil.NewWithDB(raw, "sqlite3")
		if err != nil {
			t.Fatal(err)
		}
		store := crypto.NewSQLCryptoStore(db, nil, accountID, id.DeviceID(p.Device), key)
		if upgrade {
			if err := store.DB.Upgrade(ctx); err != nil {
				t.Fatal(err)
			}
		}
		return raw, store
	}
	raw, store := open("prepared-account", key, true)
	if err := store.PutAccount(ctx, account); err != nil {
		t.Fatal(err)
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}
	raw, store = open("prepared-account", key, false)
	defer raw.Close()
	client, auth := clientFor(t, p, p.Device)
	state := mautrix.NewMemoryStateStore().(crypto.StateStore)
	mach, err := LoadVerified(ctx, client, auth, store, state, fixtureLease(true), p, fresh)
	if err != nil {
		t.Fatal(err)
	}
	mach.Destroy()
	other, empty := open("different-account", key, false)
	defer other.Close()
	if _, err := LoadVerified(ctx, client, auth, empty, state, fixtureLease(true), p, fresh); !errors.Is(err, ErrNotPrepared) {
		t.Fatalf("runtime adopted a different account or created a replacement: %v", err)
	}
	wrong, incorrect := open("prepared-account", []byte("incorrect key"), false)
	defer wrong.Close()
	if _, err := LoadVerified(ctx, client, auth, incorrect, state, fixtureLease(true), p, fresh); err == nil {
		t.Fatal("runtime loaded a store with the wrong pickle key")
	}
}
