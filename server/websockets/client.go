// Copyright 2013 The Gorilla WebSocket Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package websockets

import (
	"net/http"
	"sync/atomic"
	"time"

	"github.com/axllent/mailpit/config"
	"github.com/axllent/mailpit/internal/auth"
	"github.com/axllent/mailpit/internal/logger"
	"github.com/gorilla/websocket"
)

const (
	// Time allowed to write a message to the peer.
	writeWait = 10 * time.Second

	// Time allowed to read the next pong message from the peer.
	pongWait = 60 * time.Second

	// Send pings to peer with this period. Must be less than pongWait.
	pingPeriod = (pongWait * 9) / 10

	// maxClientMessageSize is the largest message which is read from a client, as it is sent (so a compressed
	// message is counted by its compressed size). Clients are only listened to to see if they are still there,
	// nothing is expected from them (the web UI sends nothing), so anything more than a little is not wanted.
	// Without a limit a client can send a message of any size, which is read (and decompressed, if the connection
	// is compressed, where a few kilobytes can be a gigabyte) to be thrown away.
	maxClientMessageSize = 512

	// sendBufferSize is the per-connection outbound queue. It is deliberately
	// larger than the bursts a single operation produces (bulk deletes are sent
	// as a few batched frames): a tab which is briefly busy (background tab,
	// modal open) drains the queue instead of being disconnected and losing
	// events. If it ever fills, the client is closed and catches up from the
	// replay ring on reconnect, so delivery is still complete rather than
	// silently partial.
	sendBufferSize = 2048
)

var (
	// MessageHub global
	MessageHub *Hub

	// checkOriginFunc is set at startup by the server package via SetCheckOriginFunc.
	checkOriginFunc func(*http.Request) bool
)

// SetCheckOriginFunc sets the origin validation function used by the WebSocket upgrader.
// It must be called before any connections are accepted.
func SetCheckOriginFunc(fn func(*http.Request) bool) {
	checkOriginFunc = fn
}

var upgrader = websocket.Upgrader{
	ReadBufferSize:    1024,
	WriteBufferSize:   1024,
	EnableCompression: !config.DisableHTTPCompression,
	CheckOrigin: func(r *http.Request) bool {
		if checkOriginFunc != nil {
			return checkOriginFunc(r)
		}
		// Fail closed if no check function has been registered.
		return false
	},
}

// Client is a middleman between the websocket connection and the hub.
type Client struct {
	hub *Hub

	// The websocket connection.
	conn *websocket.Conn

	// Buffered channel of outbound messages.
	send chan *websocket.PreparedMessage

	// closed is set once the outbound channel has been closed, so concurrent
	// overflow handling never closes it twice.
	closed atomic.Bool
}

// enqueue hands a prepared frame to the client's write pump. It returns false
// when the outbound queue is full; the caller then disconnects the client
// because it cannot keep up with the mailbox's event rate.
func (c *Client) enqueue(msg *websocket.PreparedMessage) bool {
	if c.closed.Load() {
		return false
	}

	select {
	case c.send <- msg:
		return true
	default:
		return false
	}
}

// disconnect tears down the slow client's connection. The write pump's
// unregister on exit removes it from the hub.
func (c *Client) disconnect() {
	_ = c.conn.Close()
}

// closeSend closes the outbound channel once, guarded against the hub and the
// write pump both reaching the cleanup path.
func (c *Client) closeSend() {
	if c.closed.CompareAndSwap(false, true) {
		close(c.send)
	}
}

// ReadPump is used here solely to monitor the connection, not to actually receive messages.
func (c *Client) readPump() {
	defer func() {
		c.hub.unregister <- c
		_ = c.conn.Close()
	}()

	for {
		_, _, err := c.conn.NextReader()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				logger.Log().Errorf("[websocket] error: %v", err.Error())
			}
			break
		}
	}
}

// WritePump pumps messages from the hub to the websocket connection.
//
// A goroutine running writePump is started for each connection. The
// application ensures that there is at most one writer to a connection by
// executing all writes from this goroutine.
func (c *Client) writePump() {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		c.hub.unregister <- c
		_ = c.conn.Close()
	}()
	for {
		select {
		case message, ok := <-c.send:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok {
				// The hub closed the channel.
				_ = c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}

			if err := c.conn.WritePreparedMessage(message); err != nil {
				return
			}
		case <-ticker.C:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, []byte{}); err != nil {
				return
			}
		}
	}
}

// ServeWs handles websocket requests from the peer.
func ServeWs(hub *Hub, w http.ResponseWriter, r *http.Request) {
	if !checkUICredentials(w, r) {
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		logger.Log().Errorf("[websocket] %s", err.Error())
		return
	}

	conn.SetReadLimit(maxClientMessageSize)

	client := &Client{hub: hub, conn: conn, send: make(chan *websocket.PreparedMessage, sendBufferSize)}
	client.hub.register <- client

	// Allow collection of memory referenced by the caller by doing all work in new goroutines.
	go client.readPump()
	go client.writePump()
}

// checkUICredentials enforces the optional basic auth shared by the websocket
// and the reconnect resync endpoint. It writes the challenge itself and
// returns false when the request must not proceed.
func checkUICredentials(w http.ResponseWriter, r *http.Request) bool {
	if auth.UICredentials == nil {
		return true
	}

	user, pass, ok := r.BasicAuth()
	if !ok || !auth.UICredentials.Match(user, pass) {
		basicAuthResponse(w)
		return false
	}

	return true
}

// BasicAuthResponse returns an basic auth response to the browser
func basicAuthResponse(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", `Basic realm="Login"`)
	w.WriteHeader(http.StatusUnauthorized)
	_, _ = w.Write([]byte("Unauthorized.\n"))
}
