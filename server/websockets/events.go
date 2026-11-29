package websockets

// Envelope is the JSON frame sent over the websocket. Seq is a monotonically
// increasing sequence number shared by all mutation events ("new", "update",
// "delete" & "truncate"). Non-mutation events ("stats", "error", ...) keep the
// Seq of the preceding mutation (0 before the first one), so clients can detect
// a gap after a reconnect and request the missing events instead of guessing.
type Envelope struct {
	Type string `json:"Type"`
	Data any    `json:"Data"`
	Seq  uint64 `json:"Seq"`
}

// Mutation marks the event types which change mailbox contents and therefore
// consume a sequence number and are kept in the replay ring.
func Mutation(eventType string) bool {
	switch eventType {
	case "new", "update", "delete", "truncate", "prune":
		return true
	default:
		return false
	}
}

// ringCapacity is the number of mutation events retained server-side for
// clients to catch up after a short disconnection. The events themselves are
// small (IDs or message summaries), and every mutation also deletes the oldest
// entry once the ring is full, so memory stays bounded.
const ringCapacity = 4096
