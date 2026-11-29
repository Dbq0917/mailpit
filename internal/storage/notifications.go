package storage

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/axllent/mailpit/config"
	"github.com/axllent/mailpit/server/websockets"
)

var bcStatsDelay atomic.Bool

// broadcastBatchSize is the maximum number of IDs carried in one websocket
// frame. A bulk operation on thousands of messages therefore produces a few
// frames instead of thousands, which is what previously overflowed a client's
// outbound queue and made a tab silently miss the tail of the change set.
const broadcastBatchSize = 500

// deleteEvent is the payload of a "delete" frame. The IDs slice holds every
// message removed by that frame, so one frame can represent an entire chunk of
// a bulk deletion. Single deletions simply arrive as a one-element slice.
type deleteEvent struct {
	IDs []string
}

// updateEvent is the payload of an "update" frame for a read/unread change.
type updateEvent struct {
	ID   string
	Read bool
}

// updateEnvelope wraps every "update" frame. Updates holds one or more changed
// message summaries (read state, tags, ...), so single edits and bulk
// read/unread operations share the same frame shape on the client side.
type updateEnvelope struct {
	Updates []any
}

// BroadcastDeletions notifies connected clients that the given messages were
// deleted, in order, batched into frames of at most broadcastBatchSize IDs.
// Every ID is included exactly once: batching changes the framing, never the
// coverage, so a client can always reconcile its full list.
func BroadcastDeletions(ids []string) {
	for _, chunk := range chunkBy(ids, broadcastBatchSize) {
		websockets.Broadcast("delete", deleteEvent{IDs: chunk})
	}
}

// BroadcastReadStatus notifies connected clients that the given messages
// changed read state, batched the same way as deletions.
func BroadcastReadStatus(ids []string, read bool) {
	for _, chunk := range chunkBy(ids, broadcastBatchSize) {
		updates := make([]any, 0, len(chunk))
		for _, id := range chunk {
			updates = append(updates, updateEvent{ID: id, Read: read})
		}
		websockets.Broadcast("update", updateEnvelope{Updates: updates})
	}
}

// BroadcastMailboxStats broadcasts the total number of messages
// displayed to the web UI, as well as the total unread messages.
// The lookup is very fast (< 10ms / 100k messages under load).
// Rate limited to 4x per second.
func BroadcastMailboxStats() {
	// only one broadcast may be pending at a time
	if !bcStatsDelay.CompareAndSwap(false, true) {
		return
	}

	goBackground(func(ctx context.Context) {
		select {
		case <-ctx.Done():
			bcStatsDelay.Store(false)
			return
		case <-time.After(250 * time.Millisecond):
		}

		bcStatsDelay.Store(false)
		b := struct {
			Total   uint64
			Unread  uint64
			Version string
		}{
			Total:   CountTotal(),
			Unread:  CountUnread(),
			Version: config.Version,
		}

		websockets.Broadcast("stats", b)
	})
}
