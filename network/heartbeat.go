package network

import (
	"context"
	"net/http"
	"time"
)

// startHeartbeat sends an interim "100 Continue" every interval while the
// handler waits on an upstream, so clients with a per-read timeout keep
// waiting. It goes quiet after limit, because a stuck upstream looks the same
// as a slow one. The caller must use the returned writer in place of w, and
// must call stop before it returns.
func startHeartbeat(w http.ResponseWriter, r *http.Request, every, limit time.Duration) (_ http.ResponseWriter, stop func()) {
	if every <= 0 || !r.ProtoAtLeast(1, 1) {
		return w, func() {}
	}
	ctx, cancel := context.WithTimeout(r.Context(), limit)
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				w.WriteHeader(http.StatusContinue)
			case <-ctx.Done():
				return
			}
		}
	}()
	stop = func() { cancel(); <-done }
	return heartbeatWriter{w, stop}, stop
}

// heartbeatWriter ends the heartbeat on first use. An interim line reads the
// header map and writes to the connection, so even Header must stop it first.
type heartbeatWriter struct {
	http.ResponseWriter
	stop func()
}

func (h heartbeatWriter) Header() http.Header {
	h.stop()
	return h.ResponseWriter.Header()
}

func (h heartbeatWriter) WriteHeader(status int) {
	h.stop()
	h.ResponseWriter.WriteHeader(status)
}

func (h heartbeatWriter) Write(b []byte) (int, error) {
	h.stop()
	return h.ResponseWriter.Write(b)
}
