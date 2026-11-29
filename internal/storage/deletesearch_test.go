package storage

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/axllent/mailpit/server/websockets"
	"github.com/gorilla/websocket"
	"github.com/jhillyerd/enmime/v2"
)

var testHubOnce sync.Once

// websocketEvents connects a client to a hub for the test, and returns a function which returns how many
// events of each type it was sent.
func websocketEvents(t *testing.T) func() (map[string]int, map[string]bool) {
	t.Helper()

	// The hub is shared by every test, and made once: the goroutines which broadcast read it, so it is only
	// set when none are running, and its own goroutine reads the logging setting, which setup() has set already.
	testHubOnce.Do(func() {
		stopBackground()

		websockets.SetCheckOriginFunc(func(*http.Request) bool { return true })
		websockets.MessageHub = websockets.NewHub()
		go websockets.MessageHub.Run()
	})
	hub := websockets.MessageHub

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { websockets.ServeWs(hub, w, r) }))

	c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		srv.Close()
		t.Fatal(err)
	}

	var (
		mu        sync.Mutex
		counts    = map[string]int{}
		deletedID = map[string]bool{}
	)

	go func() {
		for {
			_, b, err := c.ReadMessage()
			if err != nil {
				return
			}
			var m struct {
				Type string
				Data struct {
					IDs []string
				}
			}
			if json.Unmarshal(b, &m) == nil {
				mu.Lock()
				counts[m.Type]++
				for _, id := range m.Data.IDs {
					deletedID[id] = true
				}
				mu.Unlock()
			}
		}
	}()

	t.Cleanup(func() {
		_ = c.Close()
		srv.Close()
	})

	// the client is registered with the hub
	time.Sleep(200 * time.Millisecond)

	return func() (map[string]int, map[string]bool) {
		// the events are sent from goroutines
		time.Sleep(600 * time.Millisecond)

		mu.Lock()
		defer mu.Unlock()

		out := map[string]int{}
		for k, v := range counts {
			out[k] = v
		}

		ids := map[string]bool{}
		for id := range deletedID {
			ids[id] = true
		}

		return out, ids
	}
}

// The web UI is told which messages a search deleted as batched frames. A bulk delete must never fall back
// to a "prune" full reload, and every deleted ID has to be present across the frames: the original bug left
// the tail of a large deletion unannounced, so those messages stayed visible in other tabs until an F5.
func TestDeleteSearchTellsTheWebUI(t *testing.T) {
	setup("")

	for _, tt := range []struct {
		name         string
		matches      int
		deleteFrames int
	}{
		{"a few fit in one batched frame", 150, 1},
		{"one more than a frame of IDs", 1001, 3},
		{"two frames with a short last one", 2100, 5},
		{"more than a frame and a long last one", 1500, 3},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_ = DeleteAllMessages()
			ids := seedMessages(t, tt.matches, true)

			getEvents := websocketEvents(t)

			if err := DeleteSearch("common", ""); err != nil {
				t.Fatal(err)
			}

			got, deletedIDs := getEvents()
			if got["delete"] != tt.deleteFrames {
				t.Errorf("%d matches: %d delete frames, want %d", tt.matches, got["delete"], tt.deleteFrames)
			}
			if got["prune"] != 0 {
				t.Errorf("%d matches: %d prune events, want 0 (bulk deletes never force a full reload)", tt.matches, got["prune"])
			}
			// every deleted message must be announced, none may be silently dropped
			if len(deletedIDs) != tt.matches {
				t.Errorf("%d matches: %d distinct IDs announced, want %d", tt.matches, len(deletedIDs), tt.matches)
			}
			for _, id := range ids {
				if !deletedIDs[id] {
					t.Errorf("deleted message %s was not announced to the web UI", id)
				}
			}
			if CountTotal() != 0 {
				t.Errorf("%d messages are left", CountTotal())
			}
		})
	}
}

// A message which is deleted must not be served from the cache of parsed messages.
func TestDeleteSearchClearsTheEnvelopeCache(t *testing.T) {
	setup("")
	_ = DeleteAllMessages()
	ids := seedMessages(t, 2, false)

	cache := func(id string) {
		envelopeCache.Lock()
		storeEnvelopeLocked(id, &enmime.Envelope{Attachments: []*enmime.Part{{ContentType: "image/png"}}}, 10)
		envelopeCache.Unlock()
	}
	cached := func(id string) bool {
		envelopeCache.Lock()
		defer envelopeCache.Unlock()
		_, ok := envelopeCache.entries[id]

		return ok
	}

	cache(ids[0])
	cache(ids[1])

	// only the first message matches the search
	if err := DeleteSearch("common "+ids[0], ""); err != nil {
		t.Fatal(err)
	}

	if cached(ids[0]) {
		t.Error("a deleted message is still cached")
	}
	if !cached(ids[1]) {
		t.Error("control: a message which was not deleted was removed from the cache")
	}

	invalidateAllEnvelopeCache()
}
