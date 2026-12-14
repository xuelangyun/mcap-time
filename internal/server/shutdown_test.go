package server

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestIsLoopbackClient(t *testing.T) {
	tests := []struct {
		name       string
		host       string
		remoteAddr string
		want       bool
	}{
		{name: "IPv4 loopback", host: "127.0.0.1:8077", remoteAddr: "127.0.0.1:50000", want: true},
		{name: "IPv6 loopback", host: "[::1]:8077", remoteAddr: "[::1]:50000", want: true},
		{name: "localhost host", host: "localhost:8077", remoteAddr: "127.0.0.1:50000", want: true},
		{name: "remote client", host: "127.0.0.1:8077", remoteAddr: "192.168.1.20:50000", want: false},
		{name: "non-loopback host", host: "192.168.1.10:8077", remoteAddr: "127.0.0.1:50000", want: false},
		{name: "untrusted hostname", host: "example.com:8077", remoteAddr: "127.0.0.1:50000", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "http://"+tt.host+"/", nil)
			req.Host = tt.host
			req.RemoteAddr = tt.remoteAddr
			if got := isLoopbackClient(req); got != tt.want {
				t.Fatalf("isLoopbackClient() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestIsSameOriginLoopbackRequest(t *testing.T) {
	newRequest := func(origin, fetchSite string) *http.Request {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8077/api/shutdown", nil)
		req.Host = "127.0.0.1:8077"
		req.RemoteAddr = "127.0.0.1:50000"
		req.Header.Set("Origin", origin)
		if fetchSite != "" {
			req.Header.Set("Sec-Fetch-Site", fetchSite)
		}
		return req
	}

	tests := []struct {
		name string
		req  *http.Request
		want bool
	}{
		{name: "same origin", req: newRequest("http://127.0.0.1:8077", "same-origin"), want: true},
		{name: "cross origin", req: newRequest("http://evil.example", "cross-site"), want: false},
		{name: "missing origin", req: newRequest("", ""), want: false},
		{name: "cross site fetch metadata", req: newRequest("http://127.0.0.1:8077", "cross-site"), want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isSameOriginLoopbackRequest(tt.req); got != tt.want {
				t.Fatalf("isSameOriginLoopbackRequest() = %v, want %v", got, tt.want)
			}
		})
	}
}
