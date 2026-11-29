package websockets

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// readEnvelope pulls one frame and decodes it.
func readEnvelope(t *testing.T, c *websocket.Conn) Envelope {
	t.Helper()

	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, msg, err := c.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}

	var env Envelope
	if err := json.Unmarshal(msg, &env); err != nil {
		t.Fatal(err)
	}

	return env
}

// Mutation events carry strictly increasing, gap-free sequence numbers, while a
// non-mutation event merely echoes the current sequence. This numbering is what
// lets a tab prove it has not silently missed part of a bulk operation.
func TestMutationSequenceIsMonotonic(t *testing.T) {
	addr := testServer(t)
	waitClients(t, 0)

	c := dial(t, addr, false)
	waitClients(t, 1)
	defer func() { _ = c.Close() }()

	Broadcast("new", map[string]string{"ID": "m1"})
	first := readEnvelope(t, c)
	if first.Type != "new" || first.Seq != 1 {
		t.Fatalf("first mutation: type %q seq %d, want new/1", first.Type, first.Seq)
	}

	Broadcast("stats", map[string]int{"Total": 1})
	stats := readEnvelope(t, c)
	if stats.Type != "stats" || stats.Seq != 1 {
		t.Fatalf("stats frame: type %q seq %d, want stats/1 (echoed, not incremented)", stats.Type, stats.Seq)
	}

	Broadcast("delete", deletePayload(1))
	second := readEnvelope(t, c)
	if second.Type != "delete" || second.Seq != 2 {
		t.Fatalf("second mutation: type %q seq %d, want delete/2", second.Type, second.Seq)
	}

	Broadcast("truncate", nil)
	third := readEnvelope(t, c)
	if third.Type != "truncate" || third.Seq != 3 {
		t.Fatalf("third mutation: type %q seq %d, want truncate/3", third.Type, third.Seq)
	}
}

// Replay returns exactly the mutation events after the requested sequence, and
// reports a full resync once the gap has aged out of the ring.
func TestReplayFillsGapsAndDetectsOverflow(t *testing.T) {
	hub := NewHub()
	go hub.Run()

	for i := 0; i < 5; i++ {
		hub.Broadcast <- &Envelope{Type: "delete", Data: deletePayload(1)}
	}
	// let the hub process every event
	deadline := time.Now().Add(2 * time.Second)
	for hub.Replay(0).latestSeq != 5 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := hub.Replay(0).latestSeq; got != 5 {
		t.Fatalf("current seq %d, want 5", got)
	}

	missed := hub.Replay(3).events
	if len(missed) != 2 {
		t.Fatalf("replay after 3 returned %d events, want 2", len(missed))
	}
	if missed[0].Seq != 4 || missed[1].Seq != 5 {
		t.Errorf("replayed seqs %d,%d, want 4,5", missed[0].Seq, missed[1].Seq)
	}

	// nothing missing: an empty, non-nil slice so callers need no special case
	if caughtUp := hub.Replay(5).events; caughtUp == nil || len(caughtUp) != 0 {
		t.Errorf("replay after current seq = %v, want empty non-nil slice", caughtUp)
	}

	// force the earliest events out of the ring, then ask for one of them
	for i := 0; i < ringCapacity+10; i++ {
		hub.Broadcast <- &Envelope{Type: "new", Data: map[string]string{"ID": "x"}}
	}
	deadline = time.Now().Add(3 * time.Second)
	want := uint64(5 + ringCapacity + 10)
	for hub.Replay(0).latestSeq != want && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if overflow := hub.Replay(2).events; overflow != nil {
		t.Errorf("replay of an aged-out gap returned %d events, want nil (full resync)", len(overflow))
	}
}

// A client whose outbound queue is full cannot keep up. The hub drops it rather
// than stalling the other clients, and because every event is also in the
// replay ring a reconnecting client can catch up: no change is permanently lost.
func TestSlowClientIsDroppedButReplayKeepsEveryEvent(t *testing.T) {
	hub := NewHub()
	go hub.Run()

	origCheck := checkOriginFunc
	SetCheckOriginFunc(func(*http.Request) bool { return true })
	t.Cleanup(func() { checkOriginFunc = origCheck })

	// clients need a real connection because a full queue triggers a close
	newConn := func() *websocket.Conn {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			c, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				t.Errorf("upgrade: %v", err)
				return
			}
			_ = c.Close()
		}))
		t.Cleanup(srv.Close)

		c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })

		return c
	}

	// a "healthy" client with a draining send queue, and a "slow" one whose
	// queue is deliberately saturated and never drained
	healthy := &Client{hub: hub, conn: newConn(), send: make(chan *websocket.PreparedMessage, sendBufferSize)}
	slow := &Client{hub: hub, conn: newConn(), send: make(chan *websocket.PreparedMessage, sendBufferSize)}
	for i := 0; i < sendBufferSize; i++ {
		slow.send <- mustPrepared(t)
	}

	hub.register <- healthy
	hub.register <- slow
	waitHubClients(t, hub, 2)

	healthyDropped := make(chan struct{})
	go func() {
		// drain the healthy client so its queue never fills
		for range healthy.send {
		}
		close(healthyDropped)
	}()

	// the next broadcast overflows the slow client: it is removed, the healthy
	// client keeps receiving and the hub never blocks
	hub.Broadcast <- &Envelope{Type: "delete", Data: deletePayload(1)}
	waitHubClients(t, hub, 1)

	if _, ok := hub.Clients[slow]; ok {
		t.Fatal("the slow client was kept in the hub, want it dropped")
	}
	if _, ok := hub.Clients[healthy]; !ok {
		t.Fatal("the healthy client was dropped, want it retained")
	}

	// the event the slow client missed is recoverable from the replay ring
	missed := hub.Replay(0).events
	if len(missed) != 1 || missed[0].Type != "delete" || missed[0].Seq != 1 {
		t.Fatalf("replay = %+v, want the single delete event at seq 1", missed)
	}

	hub.unregister <- healthy
	<-healthyDropped
	waitHubClients(t, hub, 0)
}

func mustPrepared(t *testing.T) *websocket.PreparedMessage {
	t.Helper()

	p, err := websocket.NewPreparedMessage(websocket.TextMessage, []byte(`{"Type":"x"}`))
	if err != nil {
		t.Fatal(err)
	}

	return p
}

func waitHubClients(t *testing.T, hub *Hub, n int) {
	t.Helper()

	deadline := time.Now().Add(3 * time.Second)
	for hub.clientCount.Load() != int64(n) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := hub.clientCount.Load(); got != int64(n) {
		t.Fatalf("hub has %d clients, want %d", got, n)
	}
}

// deletePayload builds the batched delete frame shape used by the storage layer.
func deletePayload(n int) map[string][]string {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = "id"
	}

	return map[string][]string{"IDs": ids}
}

// guard against the dial helper silently changing away from a websocket URL
func TestDialAddressIsWebsocket(t *testing.T) {
	if !strings.HasPrefix(testServer(t), "ws") {
		t.Fatal("test server address is not a websocket URL")
	}
}
