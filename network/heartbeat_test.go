package network

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/textproto"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mysticryuujin/ebeacon/config"
)

const beat = 20 * time.Millisecond

func beatServer(t *testing.T, every time.Duration, node http.HandlerFunc, tweak func(*config.Config)) (*Network, *httptest.Server) {
	t.Helper()
	up := httptest.NewServer(node)
	t.Cleanup(up.Close)
	cfg := mustCfg(t, netID(t), up.URL, nil)
	cfg.Server.ContinueInterval = every
	if tweak != nil {
		tweak(cfg)
	}
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}
	s := httptest.NewServer(n)
	t.Cleanup(s.Close)
	return n, s
}

func do(t *testing.T, ctx context.Context, method, url string) (status int, hdr http.Header, body []byte, beats int32) {
	t.Helper()
	var n atomic.Int32
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{Got1xxResponse: func(code int, _ textproto.MIMEHeader) error {
		if code != 100 {
			t.Errorf("interim status %d", code)
		}
		n.Add(1)
		return nil
	}})
	req, _ := http.NewRequestWithContext(ctx, method, url, nil)
	if method == http.MethodPost {
		req.Body = io.NopCloser(strings.NewReader(`{}`))
	}
	req.Header.Set("Accept-Encoding", "gzip")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, nil, n.Load()
	}
	defer resp.Body.Close() //nolint:errcheck
	b, _ := io.ReadAll(resp.Body)
	h := resp.Header.Clone()
	h.Del("Date")
	return resp.StatusCode, h, b, n.Load()
}

func TestContinue_FinalResponseUnchanged(t *testing.T) {
	big := bytes.Repeat([]byte(`{"a":1}`), 4000)
	nodes := map[string]http.HandlerFunc{
		"ok": func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Eth-Consensus-Version", "fulu")
			w.Header().Set("Content-Type", "application/json")
			w.Write(big) //nolint:errcheck
		},
		"404": func(w http.ResponseWriter, _ *http.Request) { http.Error(w, `{"code":404}`, 404) },
		"500": func(w http.ResponseWriter, _ *http.Request) { http.Error(w, `{"code":500}`, 500) },
		"truncated": func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "99999")
			w.Write(big[:100]) //nolint:errcheck
			w.(http.Flusher).Flush()
			time.Sleep(5 * beat)
			panic(http.ErrAbortHandler)
		},
		"oversize": func(w http.ResponseWriter, _ *http.Request) { w.Write(bytes.Repeat([]byte("x"), 200_000)) }, //nolint:errcheck
	}
	for name, h := range nodes {
		for _, m := range []string{"GET", "HEAD", "POST"} {
			t.Run(name+"/"+m, func(t *testing.T) {
				t.Parallel()
				slow := func(w http.ResponseWriter, r *http.Request) { time.Sleep(5 * beat); h(w, r) }
				limit := func(c *config.Config) { c.Server.MaxResponseBodyBytes = 100_000 }
				_, off := beatServer(t, 0, slow, limit)
				_, on := beatServer(t, beat, slow, limit)
				s0, h0, b0, n0 := do(t, t.Context(), m, off.URL+"/eth/v1/beacon/states/head/validators")
				s1, h1, b1, n1 := do(t, t.Context(), m, on.URL+"/eth/v1/beacon/states/head/validators")
				if s0 == 0 || s0 != s1 || !reflect.DeepEqual(h0, h1) || !bytes.Equal(b0, b1) {
					t.Fatalf("off %d %v %d bytes\non  %d %v %d bytes", s0, h0, len(b0), s1, h1, len(b1))
				}
				if n0 != 0 || n1 == 0 {
					t.Fatalf("interim lines: off=%d on=%d", n0, n1)
				}
			})
		}
	}
}

func TestContinue_LeaderDisconnectKeepsSharedFetch(t *testing.T) {
	var hits atomic.Int32
	_, s := beatServer(t, beat, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		time.Sleep(15 * beat)
		io.WriteString(w, `{"data":[]}`) //nolint:errcheck
	}, nil)
	ctx, cancel := context.WithCancel(t.Context())
	url := s.URL + "/eth/v1/beacon/states/head/fork"
	go do(t, ctx, "GET", url)
	time.Sleep(3 * beat)
	time.AfterFunc(3*beat, cancel)
	status, _, body, beats := do(t, t.Context(), "GET", url)
	if status != 200 || string(body) != `{"data":[]}` || beats == 0 || hits.Load() != 1 {
		t.Fatalf("status=%d body=%q beats=%d node hits=%d", status, body, beats, hits.Load())
	}
}

func TestContinue_ClientDisconnectKeepsBreakerClosed(t *testing.T) {
	n, s := beatServer(t, beat, func(_ http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body) //nolint:errcheck
		<-r.Context().Done()
	}, func(c *config.Config) {
		c.Failsafe.CircuitBreaker = &config.CircuitBreakerConfig{FailureThreshold: 1, SuccessThreshold: 1, HalfOpenAfter: time.Hour}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*beat)
	defer cancel()
	do(t, ctx, "POST", s.URL+"/eth/v1/beacon/states/head/validators")
	time.Sleep(5 * beat)
	if u := n.pool.ByID("u1"); !u.IsReady() || u.ActiveConns() != 0 {
		t.Fatalf("ready=%v active=%d", u.IsReady(), u.ActiveConns())
	}
}

func TestContinue_NotSentToHTTP10(t *testing.T) {
	_, s := beatServer(t, beat, func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(5 * beat)
		io.WriteString(w, `{}`) //nolint:errcheck
	}, nil)
	c, err := net.Dial("tcp", s.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()                                            //nolint:errcheck
	fmt.Fprint(c, "GET /eth/v1/node/version HTTP/1.0\r\n\r\n") //nolint:errcheck
	line, _ := bufio.NewReader(c).ReadString('\n')
	if !strings.Contains(line, " 200 ") {
		t.Fatalf("first line %q", line)
	}
}

type continueCounter struct {
	http.ResponseWriter
	n int
}

func (c *continueCounter) WriteHeader(int) { c.n++ }

// Past the cap eBeacon goes quiet, so a client's own read timeout works again.
func TestContinue_StopsAtCap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := &continueCounter{}
		_, stop := startHeartbeat(w, httptest.NewRequest("POST", "/", nil), 5*time.Second, 62*time.Second)
		time.Sleep(10 * time.Minute)
		stop()
		stop()
		if w.n != 12 {
			t.Fatalf("sent %d interim lines, want 12", w.n)
		}
	})
}

// Any use of the response must end the heartbeat, or the two would race on w.
func TestContinue_StopsOnFirstUse(t *testing.T) {
	for name, use := range map[string]func(http.ResponseWriter){
		"Header":      func(w http.ResponseWriter) { w.Header() },
		"WriteHeader": func(w http.ResponseWriter) { w.WriteHeader(200) },
		"Write":       func(w http.ResponseWriter) { w.Write(nil) }, //nolint:errcheck
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				inner := &continueCounter{ResponseWriter: httptest.NewRecorder()}
				w, stop := startHeartbeat(inner, httptest.NewRequest("POST", "/", nil), 5*time.Second, time.Minute)
				defer stop()
				time.Sleep(12 * time.Second)
				use(w)
				sent := inner.n
				time.Sleep(time.Minute)
				if sent < 2 || inner.n != sent {
					t.Fatalf("interim lines: %d at first use, %d after", sent, inner.n)
				}
			})
		})
	}
}

// A 100 sent past the server's write deadline (maxTimeout + 5s) cancels the
// request, so a stuck node would look like a client that left.
func TestContinue_CapWithinMaxTimeout(t *testing.T) {
	cfg := mustCfg(t, netID(t), "http://127.0.0.1:1", nil)
	cfg.Server.ContinueMaxWait, cfg.Server.MaxTimeout = time.Hour, 30*time.Second
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}
	if n.continueMaxWait != 30*time.Second {
		t.Fatalf("continueMaxWait = %v, want 30s", n.continueMaxWait)
	}
}

// slowWriter records every status and takes five beats to write the body.
type slowWriter struct {
	http.ResponseWriter
	mu    sync.Mutex
	codes []int
}

func (s *slowWriter) WriteHeader(code int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.codes = append(s.codes, code)
}

func (s *slowWriter) Write(b []byte) (int, error) {
	time.Sleep(5 * beat)
	return len(b), nil
}

func TestContinue_NothingAfterFinalStatus(t *testing.T) {
	n, _ := beatServer(t, beat, func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(5 * beat)
		io.WriteString(w, `{}`) //nolint:errcheck
	}, nil)
	w := &slowWriter{ResponseWriter: httptest.NewRecorder()}
	n.ServeHTTP(w, httptest.NewRequest("GET", "/eth/v1/node/version", nil))
	if len(w.codes) < 2 || w.codes[0] != 100 || w.codes[len(w.codes)-1] != 200 {
		t.Fatalf("statuses %v", w.codes)
	}
}
