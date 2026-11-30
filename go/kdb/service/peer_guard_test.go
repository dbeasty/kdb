package service

import (
	"strings"
	"testing"
)

func TestIsLoopbackListenAddr(t *testing.T) {
	cases := map[string]bool{
		"127.0.0.1:9091":                 true,
		"localhost:9091":                 true,
		"[::1]:9091":                     true,
		"tcp://127.0.0.1:9091?bind=true": true,
		"tcps://localhost:9091":          true,
		"kdb+tcp://[::1]:9091?bind=true": true,
		"ws://127.0.0.1:8080":            true,
		"tcp://127.0.0.1":                true,
		":9091":                          false,
		"0.0.0.0:9091":                   false,
		"[::]:9091":                      false,
		"tcp://0.0.0.0:9091?bind=true":   false,
		"tcp://:9091":                    false,
		"kdb+tcps://192.168.1.10:9091":   false,
		"tcp://nas.local:9091":           false,
		"10.0.0.5:9091":                  false,
		"not a uri ://":                  false,
	}
	for addr, want := range cases {
		if got := isLoopbackListenAddr(addr); got != want {
			t.Errorf("isLoopbackListenAddr(%q) = %v, want %v", addr, got, want)
		}
	}
}

func TestCheckPeerListeners(t *testing.T) {
	const open = "tcp://0.0.0.0:9091?bind=true"
	const loop = "tcp://127.0.0.1:9091?bind=true"
	cases := []struct {
		name               string
		peer, http         string
		rbac, peerOpen     bool
		wantErr, wantInErr string
	}{
		{name: "both disabled"},
		{name: "loopback peer", peer: loop},
		{name: "loopback http", http: "127.0.0.1:8080"},
		{name: "open peer refused", peer: open, wantErr: "--peer-addr"},
		{name: "open http refused", peer: loop, http: ":8080", wantErr: "--peer-http"},
		{name: "open peer with rbac", peer: open, http: ":8080", rbac: true},
		{name: "open peer with --peer-open", peer: open, http: ":8080", peerOpen: true},
	}
	for _, c := range cases {
		err := checkPeerListeners(c.peer, c.http, c.rbac, c.peerOpen)
		if c.wantErr == "" {
			if err != nil {
				t.Errorf("%s: unexpected error %v", c.name, err)
			}
			continue
		}
		if err == nil {
			t.Errorf("%s: want an error naming %s, got none", c.name, c.wantErr)
			continue
		}
		if !strings.Contains(err.Error(), c.wantErr) || !strings.Contains(err.Error(), "--peer-open") {
			t.Errorf("%s: error %q should name %s and the --peer-open escape", c.name, err, c.wantErr)
		}
	}
}
