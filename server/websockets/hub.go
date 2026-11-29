// Package websockets is used to broadcast messages to connected clients
package websockets

import (
	"encoding/json"
	"sync/atomic"

	"github.com/axllent/mailpit/internal/logger"
	"github.com/gorilla/websocket"
)

// broadcastBuffer is how many framed events the hub accepts ahead of delivery.
// A bulk operation emits only a handful of batched frames, but a flood of new
// mail must not block the SMTP ingest path while the hub loop is fanning out.
const broadcastBuffer = 1024

// Hub maintains the set of active clients and broadcasts messages to the
// clients.
type Hub struct {
	// Registered clients.
	Clients map[*Client]bool

	// Inbound events waiting to be fanned out.
	Broadcast chan *Envelope

	// register requests from the clients.
	register chan *Client

	// Unregister requests from clients.
	unregister chan *Client

	// clientCount is an atomic count of connected clients, safe for concurrent reads.
	clientCount atomic.Int64

	// seq is the sequence number of the latest mutation event. Only touched by
	// the hub goroutine in Run.
	seq uint64

	// ring retains the most recent mutation events for reconnect replay. Only
	// touched by the hub goroutine in Run.
	ring []Envelope

	// replay requests the stored mutation events with a sequence greater than
	// afterSeq. A nil reply means the gap has aged out of the ring and the
	// caller must do a full resync instead.
	replay chan replayRequest
}

type replayRequest struct {
	afterSeq uint64
	reply    chan replayResult
}

// replayResult is the atomic outcome of a catch-up query: the missed events
// together with the sequence current at the same instant.
type replayResult struct {
	events    []Envelope
	latestSeq uint64
}

// NewHub returns a new hub configuration
func NewHub() *Hub {
	return &Hub{
		Broadcast:  make(chan *Envelope, broadcastBuffer),
		register:   make(chan *Client),
		unregister: make(chan *Client),
		Clients:    make(map[*Client]bool),
		replay:     make(chan replayRequest),
	}
}

// Run runs the listener
func (h *Hub) Run() {
	for {
		select {
		case client := <-h.register:
			if _, ok := h.Clients[client]; !ok {
				logger.Log().Debugf("[websocket] client %s connected", client.conn.RemoteAddr().String())
				h.Clients[client] = true
				h.clientCount.Add(1)
			}
		case client := <-h.unregister:
			if _, ok := h.Clients[client]; ok {
				logger.Log().Debugf("[websocket] client %s disconnected", client.conn.RemoteAddr().String())
				delete(h.Clients, client)
				client.closeSend()
				h.clientCount.Add(-1)
			}
		case event := <-h.Broadcast:
			if Mutation(event.Type) {
				h.seq++
				event.Seq = h.seq
				h.ring = append(h.ring, *event)
				if len(h.ring) > ringCapacity {
					h.ring = h.ring[len(h.ring)-ringCapacity:]
				}
			} else {
				event.Seq = h.seq
			}

			payload, err := json.Marshal(event)
			if err != nil {
				logger.Log().Errorf("[websocket] broadcast received invalid data: %s", err.Error())
				continue
			}

			prepared, err := websocket.NewPreparedMessage(websocket.TextMessage, payload)
			if err != nil {
				logger.Log().Errorf("[websocket] error preparing message: %s", err.Error())
				continue
			}
			for client := range h.Clients {
				// Delivery is non-blocking: a client whose outbound buffer is
				// full cannot keep up, so it is disconnected rather than
				// stalling every other client. On reconnect it replays the
				// missed events from the ring, so nothing is lost permanently.
				if !client.enqueue(prepared) {
					client.disconnect()
					delete(h.Clients, client)
					h.clientCount.Add(-1)
				}
			}
		case req := <-h.replay:
			req.reply <- replayResult{events: h.replayLocked(req.afterSeq), latestSeq: h.seq}
		}
	}
}

// replayLocked returns mutation events with a sequence greater than afterSeq.
// It returns nil if the first missing event has aged out of the ring, which
// tells the caller the gap can no longer be filled incrementally.
func (h *Hub) replayLocked(afterSeq uint64) []Envelope {
	if afterSeq >= h.seq {
		return []Envelope{}
	}

	oldest := uint64(1)
	if len(h.ring) > 0 {
		oldest = h.ring[0].Seq
	}

	if afterSeq+1 < oldest {
		return nil
	}

	start := int(afterSeq + 1 - oldest)
	if start < 0 || start > len(h.ring) {
		return nil
	}

	missed := make([]Envelope, len(h.ring)-start)
	copy(missed, h.ring[start:])

	return missed
}

// Replay returns the mutation events published after afterSeq alongside the
// sequence current at that same instant. A nil events slice means the gap has
// aged out of the ring and the caller needs a full resync.
func (h *Hub) Replay(afterSeq uint64) replayResult {
	req := replayRequest{afterSeq: afterSeq, reply: make(chan replayResult, 1)}
	h.replay <- req

	return <-req.reply
}

// Broadcast will spawn a broadcast message to all connected clients
func Broadcast(t string, msg any) {
	if MessageHub == nil {
		return
	}

	MessageHub.Broadcast <- &Envelope{Type: t, Data: msg}
}

// BroadCastClientError is a wrapper to broadcast client errors to the web UI
func BroadCastClientError(severity, errorType, ip, message string) {
	msg := struct {
		Level   string
		Type    string
		IP      string
		Message string
	}{
		severity,
		errorType,
		ip,
		message,
	}

	Broadcast("error", msg)
}
