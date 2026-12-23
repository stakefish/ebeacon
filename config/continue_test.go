package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoad_ContinueInterval(t *testing.T) {
	for _, tc := range []struct {
		name, server  string
		ok            bool
		interval, max time.Duration
	}{
		{"off by default", "", true, 0, 60 * time.Second},
		{"on with default cap", ", continueInterval: 5s", true, 5 * time.Second, 60 * time.Second},
		{"on with cap", ", continueInterval: 5s, continueMaxWait: 2m", true, 5 * time.Second, 2 * time.Minute},
		{"negative interval", ", continueInterval: -1s", false, 0, 0},
		{"negative cap", ", continueInterval: 5s, continueMaxWait: -1s", false, 0, 0},
		{"cap shorter than interval", ", continueInterval: 5s, continueMaxWait: 3s", false, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "c.yaml")
			y := "server: { port: 5555" + tc.server + " }\nnetworks:\n  - id: mainnet\n    upstreams: [{ id: a, url: \"http://127.0.0.1:1\" }]\n"
			if err := os.WriteFile(p, []byte(y), 0o600); err != nil {
				t.Fatal(err)
			}
			c, err := Load(p)
			if (err == nil) != tc.ok {
				t.Fatalf("err = %v, want ok=%v", err, tc.ok)
			}
			if tc.ok && (c.Server.ContinueInterval != tc.interval || c.Server.ContinueMaxWait != tc.max) {
				t.Fatalf("got %v / %v", c.Server.ContinueInterval, c.Server.ContinueMaxWait)
			}
		})
	}
}
