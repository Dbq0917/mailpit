package smtpd

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"

	"github.com/axllent/mailpit/config"
	"github.com/axllent/mailpit/internal/storage"
)

func TestConcurrentConnectionsSameMessageID(t *testing.T) {
	original := config.IgnoreDuplicateIDs
	config.IgnoreDuplicateIDs = true
	t.Cleanup(func() {
		config.IgnoreDuplicateIDs = original
		if err := storage.InitDB(); err != nil {
			t.Errorf("restore database configuration: %v", err)
		}
		if err := storage.DeleteAllMessages(); err != nil {
			t.Errorf("clear messages: %v", err)
		}
	})

	if err := storage.InitDB(); err != nil {
		t.Fatalf("initialise database: %v", err)
	}
	if err := storage.DeleteAllMessages(); err != nil {
		t.Fatalf("clear messages: %v", err)
	}

	server := &Server{MsgIDHandler: SaveToDatabase, DisableReverseDNS: true}
	connections := []net.Conn{newConn(t, server), newConn(t, server)}
	for _, conn := range connections {
		t.Cleanup(func() { _ = conn.Close() })
		cmdCode(t, conn, "EHLO host.example.com", "250")
		cmdCode(t, conn, "MAIL FROM:<sender@example.com>", "250")
		cmdCode(t, conn, "RCPT TO:<recipient@example.com>", "250")
		cmdCode(t, conn, "DATA", "354")
	}

	message := "Message-ID: <same-connection-race@example.com>\r\n" +
		"From: sender@example.com\r\n" +
		"To: recipient@example.com\r\n" +
		"Subject: concurrent delivery\r\n\r\n" +
		strings.Repeat("body\r\n", 1024) +
		".\r\n"

	var (
		responses = make([]string, len(connections))
		errs      = make([]error, len(connections))
		wg        sync.WaitGroup
	)

	start := make(chan struct{})
	for i, conn := range connections {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start

			if _, err := fmt.Fprint(conn, message); err != nil {
				errs[i] = err
				return
			}
			responses[i], errs[i] = bufio.NewReader(conn).ReadString('\n')
		}()
	}

	close(start)
	wg.Wait()

	for i := range connections {
		if errs[i] != nil {
			t.Fatalf("connection %d: %v", i, errs[i])
		}
		if !strings.HasPrefix(responses[i], "250 ") {
			t.Fatalf("connection %d got %q, want a 250 response", i, responses[i])
		}
	}

	if got := storage.CountTotal(); got != 1 {
		t.Fatalf("stored %d messages from two connections, want 1", got)
	}
}
