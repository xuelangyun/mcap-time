package main

import "testing"

func TestMakeBrowserURL(t *testing.T) {
	tests := []struct {
		name       string
		listenAddr string
		want       string
	}{
		{name: "loopback", listenAddr: "127.0.0.1:8077", want: "http://127.0.0.1:8077"},
		{name: "wildcard IPv4", listenAddr: "0.0.0.0:8077", want: "http://127.0.0.1:8077"},
		{name: "empty host", listenAddr: ":8077", want: "http://127.0.0.1:8077"},
		{name: "wildcard IPv6", listenAddr: "[::]:8077", want: "http://127.0.0.1:8077"},
		{name: "hostname", listenAddr: "localhost:8077", want: "http://localhost:8077"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := makeBrowserURL(tt.listenAddr)
			if err != nil {
				t.Fatalf("makeBrowserURL() error = %v", err)
			}
			if got != tt.want {
				t.Fatalf("makeBrowserURL() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestMakeBrowserURLRejectsInvalidAddress(t *testing.T) {
	if _, err := makeBrowserURL("not-a-host-port"); err == nil {
		t.Fatal("makeBrowserURL() expected an error for an invalid listen address")
	}
}
