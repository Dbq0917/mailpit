package websockets

import (
	"encoding/json"
	"net/http"
	"strconv"
)

// ResyncResponse is returned to a client which reconnected and needs to catch
// up. FullResync is true when the requested sequence gap has aged out of the
// replay ring and the client must reload its view; otherwise Events holds every
// mutation the client missed, in order.
type ResyncResponse struct {
	FullResync bool       `json:"FullResync"`
	LatestSeq  uint64     `json:"LatestSeq"`
	Events     []Envelope `json:"Events"`
}

// ServeResync answers a reconnecting client's request for the mutation events
// published after the "after" query parameter (its last applied sequence).
func ServeResync(hub *Hub, w http.ResponseWriter, r *http.Request) {
	if !checkUICredentials(w, r) {
		return
	}

	after, err := strconv.ParseUint(r.URL.Query().Get("after"), 10, 64)
	if err != nil {
		after = 0
	}

	result := hub.Replay(after)

	resp := ResyncResponse{
		FullResync: result.events == nil,
		LatestSeq:  result.latestSeq,
		Events:     result.events,
	}
	if resp.Events == nil {
		resp.Events = []Envelope{}
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}
