package storage

import (
	"fmt"
	"sync"
	"testing"

	"github.com/axllent/mailpit/config"
)

func insertTestMessage(t *testing.T, id, messageID string) {
	t.Helper()

	_, err := db.Exec(fmt.Sprintf(`INSERT INTO %s
		(Created, ID, MessageID, Subject, Metadata, Size, Inline, Attachments, SearchText, Read)
		VALUES (?, ?, ?, ?, ?, ?, 0, 0, '', 0)`, tenant("mailbox")),
		1, id, messageID, "subject", "{}", 1)
	if err != nil {
		t.Fatalf("insert %s: %v", id, err)
	}
}

func TestConcurrentDuplicateMessageIDs(t *testing.T) {
	original := config.IgnoreDuplicateIDs
	config.IgnoreDuplicateIDs = true
	t.Cleanup(func() { config.IgnoreDuplicateIDs = original })

	setup("")
	defer Close()

	raw := []byte("From: sender@example.com\r\n" +
		"To: recipient@example.com\r\n" +
		"Message-ID: <concurrent-duplicate@example.com>\r\n" +
		"Subject: duplicate\r\n\r\nbody\r\n")

	var (
		ids  = make([]string, 2)
		errs = make([]error, 2)
		wg   sync.WaitGroup
	)

	start := make(chan struct{})
	for i := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ids[i], errs[i] = Store(&raw, nil)
		}()
	}

	close(start)
	wg.Wait()

	stored := 0
	for i, err := range errs {
		if err != nil {
			t.Fatalf("store %d: %v", i, err)
		}
		if ids[i] != "" {
			stored++
		}
	}

	if stored != 1 {
		t.Fatalf("%d of 2 concurrent inserts were accepted, want 1", stored)
	}
	if got := CountTotal(); got != 1 {
		t.Fatalf("stored %d messages, want 1", got)
	}
}

func TestConcurrentMessagesWithoutMessageID(t *testing.T) {
	original := config.IgnoreDuplicateIDs
	config.IgnoreDuplicateIDs = true
	t.Cleanup(func() { config.IgnoreDuplicateIDs = original })

	setup("")
	defer Close()

	raw := []byte("From: sender@example.com\r\n" +
		"To: recipient@example.com\r\n" +
		"Subject: no message id\r\n\r\nbody\r\n")

	var (
		ids  = make([]string, 2)
		errs = make([]error, 2)
		wg   sync.WaitGroup
	)

	start := make(chan struct{})
	for i := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ids[i], errs[i] = Store(&raw, nil)
		}()
	}

	close(start)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("store %d: %v", i, err)
		}
		if ids[i] == "" {
			t.Fatalf("store %d was ignored for having no Message-ID", i)
		}
	}

	if got := CountTotal(); got != 2 {
		t.Fatalf("stored %d messages without a Message-ID, want 2", got)
	}
}

func TestDuplicateMessageIDMigration(t *testing.T) {
	original := config.IgnoreDuplicateIDs
	config.IgnoreDuplicateIDs = false
	t.Cleanup(func() { config.IgnoreDuplicateIDs = original })

	setup("")
	defer Close()

	insertTestMessage(t, "duplicate-old", "duplicate@example.com")
	insertTestMessage(t, "duplicate-new", "duplicate@example.com")
	insertTestMessage(t, "empty-old", "")
	insertTestMessage(t, "empty-new", "")

	for _, id := range []string{"duplicate-old", "duplicate-new"} {
		if _, err := db.Exec(fmt.Sprintf(`INSERT INTO %s (ID, Email, Compressed) VALUES (?, ?, 0)`, tenant("mailbox_data")), id, "body"); err != nil {
			t.Fatalf("insert data for %s: %v", id, err)
		}
	}
	if _, err := db.Exec(fmt.Sprintf(`INSERT INTO %s (ID, TagID) VALUES (?, ?), (?, ?)`, tenant("message_tags")),
		"duplicate-old", 1, "duplicate-new", 2); err != nil {
		t.Fatalf("insert tags: %v", err)
	}

	// Re-run the schema which adds the unique Message-ID index.
	if _, err := db.Exec(`DELETE FROM `+tenant("schemas")+` WHERE Version = ?`, "1.35.0"); err != nil {
		t.Fatalf("remove schema marker: %v", err)
	}
	if err := dbApplySchemas(); err != nil {
		t.Fatalf("apply schema: %v", err)
	}

	if got := CountTotal(); got != 3 {
		t.Fatalf("stored %d messages after migration, want 3", got)
	}

	var kept string
	if err := db.QueryRow(`SELECT ID FROM `+tenant("mailbox")+` WHERE MessageID = ?`, "duplicate@example.com").Scan(&kept); err != nil {
		t.Fatalf("select kept message: %v", err)
	}
	if kept != "duplicate-old" {
		t.Fatalf("kept message %q, want the oldest duplicate", kept)
	}

	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM `+tenant("mailbox_data")+` WHERE ID = ?`, "duplicate-new").Scan(&count); err != nil {
		t.Fatalf("count duplicate data: %v", err)
	}
	if count != 0 {
		t.Fatal("the removed message's data was not deleted")
	}

	if err := db.QueryRow(`SELECT COUNT(*) FROM `+tenant("message_tags")+` WHERE ID = ?`, kept).Scan(&count); err != nil {
		t.Fatalf("count kept tags: %v", err)
	}
	if count != 2 {
		t.Fatalf("kept message has %d tags, want both duplicate messages' tags", count)
	}

	_, err := db.Exec(fmt.Sprintf(`INSERT INTO %s
		(Created, ID, MessageID, Subject, Metadata, Size, Inline, Attachments, SearchText, Read)
		VALUES (?, ?, ?, ?, ?, ?, 0, 0, '', 0)`, tenant("mailbox")),
		1, "duplicate-again", "duplicate@example.com", "subject", "{}", 1)
	if err == nil {
		t.Fatal("a duplicate Message-ID was inserted after the migration")
	}

	insertTestMessage(t, "empty-later", "")
	if got := CountTotal(); got != 4 {
		t.Fatalf("stored %d messages after empty Message-ID insert, want 4", got)
	}
}

func TestEnablingDuplicateMessageIDCheckMergesExistingDuplicates(t *testing.T) {
	original := config.IgnoreDuplicateIDs
	config.IgnoreDuplicateIDs = false
	t.Cleanup(func() { config.IgnoreDuplicateIDs = original })

	setup("")
	defer Close()

	insertTestMessage(t, "duplicate-old", "enabled-later@example.com")
	insertTestMessage(t, "duplicate-new", "enabled-later@example.com")

	config.IgnoreDuplicateIDs = true
	if err := InitDB(); err != nil {
		t.Fatalf("enable duplicate checking: %v", err)
	}

	if got := CountTotal(); got != 1 {
		t.Fatalf("stored %d messages after enabling duplicate checking, want 1", got)
	}

	var kept string
	if err := db.QueryRow(`SELECT ID FROM `+tenant("mailbox")+` WHERE MessageID = ?`, "enabled-later@example.com").Scan(&kept); err != nil {
		t.Fatalf("select kept message: %v", err)
	}
	if kept != "duplicate-old" {
		t.Fatalf("kept message %q, want the oldest duplicate", kept)
	}
}
