package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/axllent/mailpit/config"
	"github.com/axllent/mailpit/internal/logger"
)

// seedBigMessages inserts n messages with payload bytes of payloadSize straight into the tables,
// returning their IDs. The large payloads create real database pages that appear on the freelist
// once the messages are deleted.
func seedBigMessages(t *testing.T, n, payloadSize int) []string {
	t.Helper()

	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()

	m, err := tx.Prepare(fmt.Sprintf(`INSERT INTO %s (Created, ID, MessageID, Subject, Metadata, Size, Inline, Attachments, SearchText, MetaSearchText, Read, Snippet) VALUES(?,?,?,?,?,?,0,0,?,?,?,?)`, tenant("mailbox")))
	if err != nil {
		t.Fatal(err)
	}
	d, err := tx.Prepare(fmt.Sprintf(`INSERT INTO %s (ID, Email, Compressed) VALUES(?, ?, 0)`, tenant("mailbox_data")))
	if err != nil {
		t.Fatal(err)
	}

	payload := strings.Repeat("x", payloadSize)
	now := time.Now().UnixMilli()
	ids := make([]string, n)

	for i := range n {
		id := fmt.Sprintf("reclaim%07d", i)
		ids[i] = id

		if _, err := m.Exec(now-int64(i), id, "m"+id, "subject", "{}", payloadSize, "common "+id, "{}", 0, "snippet"); err != nil {
			t.Fatal(err)
		}
		if _, err := d.Exec(id, payload); err != nil {
			t.Fatal(err)
		}
	}

	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	return ids
}

func freelistCount(t *testing.T) int64 {
	t.Helper()

	n, err := pragmaInt("PRAGMA freelist_count")
	if err != nil {
		t.Fatal(err)
	}

	return n
}

// setupReclaimDB opens an isolated database in a temporary directory so the test can inspect its
// files on disk without interfering with the shared test database.
func setupReclaimDB(t *testing.T) string {
	t.Helper()

	dir := t.TempDir()
	dbPath := filepath.Join(dir, "reclaim.db")

	stopBackground()

	if !logger.NoLogging {
		logger.NoLogging = true
	}

	config.MaxMessages = 0
	config.DisableAutoVACUUM = false
	config.Database = dbPath
	config.TenantID = config.DBTenantID("")

	if err := InitDB(); err != nil {
		t.Fatal(err)
	}

	if err := DeleteAllMessages(); err != nil {
		t.Fatal(err)
	}

	return dbPath
}

// The database must be in incremental auto-vacuum mode so deleted space can be reclaimed in batches
// without rewriting the whole file, and the configuration is a persistent no-op once applied.
func TestIncrementalAutoVacuumConfigured(t *testing.T) {
	setup("")

	if sqlDriver != "sqlite" {
		t.Skip("auto_vacuum is SQLite-specific")
	}

	mode, err := pragmaInt("PRAGMA auto_vacuum")
	if err != nil {
		t.Fatal(err)
	}

	if mode != 2 {
		t.Fatalf("auto_vacuum = %d, want 2 (INCREMENTAL)", mode)
	}

	// applying it again must not rebuild an existing database
	if err := configureIncrementalAutoVacuum(); err != nil {
		t.Fatal(err)
	}

	mode, err = pragmaInt("PRAGMA auto_vacuum")
	if err != nil {
		t.Fatal(err)
	}

	if mode != 2 {
		t.Fatalf("auto_vacuum = %d after reconfiguration, want 2", mode)
	}
}

// Deleted pages are reclaimed in bounded runs until the freelist is fully drained, the main database
// file shrinks, the WAL file is truncated and the deleted-size accounting is reset. This works while
// the database is written to on every run, with no dependence on an idle period.
func TestReclaimDeletedSpace(t *testing.T) {
	if sqlDriver != "sqlite" || config.DisableWAL {
		t.Skip("reclamation test needs local SQLite in WAL mode")
	}

	dbPath := setupReclaimDB(t)

	ids := seedBigMessages(t, 600, 64*1024)

	if err := DeleteMessages(ids); err != nil {
		t.Fatal(err)
	}

	addDeletedSize(12345)

	if free := freelistCount(t); free < minReclaimFreePages {
		t.Fatalf("freelist_count = %d after deleting large messages, want at least %d", free, minReclaimFreePages)
	}

	sizeAfterDelete := DbSize()

	// keep reclaiming across runs: a run may stop at its time limit and the following run carries on
	deadline := time.Now().Add(30 * time.Second)
	for freelistCount(t) > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("freelist still has %d page(s) after repeated reclamation", freelistCount(t))
		}

		runStart := time.Now()
		reclaimDeletedSpace()

		// every run is bounded so the single database connection (and the API) cannot stall for long
		if d := time.Since(runStart); d > 2*time.Second {
			t.Fatalf("reclaimDeletedSpace took %s, want under 2s per run", d)
		}
	}

	if got := DbSize(); got >= sizeAfterDelete {
		t.Fatalf("database size = %d after reclamation, want less than %d", got, sizeAfterDelete)
	}

	if got := getDeletedSize(); got != 0 {
		t.Fatalf("DeletedSize = %d after full reclamation, want 0", got)
	}

	// the WAL must converge: it grows with each batch of deletions and is truncated back to a small
	// bounded size once the freelist is drained, rather than growing without being reclaimed
	walPath := dbPath + "-wal"

	moreIDs := seedBigMessages(t, 200, 64*1024)
	if err := DeleteMessages(moreIDs); err != nil {
		t.Fatal(err)
	}

	walAfterDelete, err := os.Stat(walPath)
	if err != nil || walAfterDelete.Size() == 0 {
		t.Fatalf("WAL file %s did not grow after further deletions", filepath.Base(walPath))
	}

	reclaimDeletedSpace()

	walAfterReclaim, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}

	// the leftover is at most a single 4 KiB WAL header/frame; it must not stay at the grown size
	if walAfterReclaim.Size() >= walAfterDelete.Size() || walAfterReclaim.Size() > 8*1024 {
		t.Fatalf("WAL file is %d bytes after reclamation, want it truncated from %d to under 8 KiB",
			walAfterReclaim.Size(), walAfterDelete.Size())
	}
}

// A handful of deletions below the freelist threshold must not trigger reclamation every minute.
func TestReclaimSkipsSmallFreelist(t *testing.T) {
	setup("")

	if sqlDriver != "sqlite" {
		t.Skip("reclamation is SQLite-specific")
	}

	ids := seedBigMessages(t, 2, 1024)

	if err := DeleteMessages(ids); err != nil {
		t.Fatal(err)
	}

	freeBefore := freelistCount(t)
	sizeBefore := DbSize()

	if freeBefore >= minReclaimFreePages {
		t.Skipf("test data produced %d freelist pages, need fewer than %d", freeBefore, minReclaimFreePages)
	}

	reclaimDeletedSpace()

	if got := freelistCount(t); got != freeBefore {
		t.Fatalf("freelist_count = %d after reclamation, want unchanged %d", got, freeBefore)
	}

	if got := DbSize(); got != sizeBefore {
		t.Fatalf("database size = %d after skipped reclamation, want unchanged %d", got, sizeBefore)
	}
}

// The --disable-auto-vacuum setting must leave both the freelist and the database file untouched.
func TestReclaimDisabled(t *testing.T) {
	// set the flag before InitDB so both the startup conversion and the cron job are disabled,
	// then open an isolated database in a temporary directory
	original := config.DisableAutoVACUUM
	stopBackground()
	config.DisableAutoVACUUM = true

	dir := t.TempDir()
	config.MaxMessages = 0
	config.Database = filepath.Join(dir, "disabled-vacuum.db")
	config.TenantID = config.DBTenantID("")

	if err := InitDB(); err != nil {
		t.Fatal(err)
	}

	if sqlDriver != "sqlite" {
		t.Skip("reclamation is SQLite-specific")
	}

	ids := seedBigMessages(t, 100, 16*1024)

	if err := DeleteMessages(ids); err != nil {
		t.Fatal(err)
	}

	freeBefore := freelistCount(t)
	sizeBefore := DbSize()

	if freeBefore == 0 {
		t.Fatal("deletions did not produce a freelist with auto-vacuum disabled")
	}

	reclaimDeletedSpace()

	if got := freelistCount(t); got != freeBefore {
		t.Fatalf("freelist_count = %d with auto-vacuum disabled, want unchanged %d", got, freeBefore)
	}

	if got := DbSize(); got != sizeBefore {
		t.Fatalf("database size = %d with auto-vacuum disabled, want unchanged %d", got, sizeBefore)
	}

	// stop the background goroutines before touching the global flag again, so a later test's
	// cron cannot read it concurrently
	stopBackground()
	config.DisableAutoVACUUM = original
}
