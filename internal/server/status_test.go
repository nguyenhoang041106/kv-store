package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestStatusPage(t *testing.T) {
	s, addr := start(t, nil, Config{})
	c := dial(t, addr)
	for _, cmd := range []string{"SET a 1", "SET b 2", "GET a", "NOSUCH"} {
		c.Do(strings.Fields(cmd)...)
	}
	ask := func(method, host, path string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, nil)
		r.Host = host
		w := httptest.NewRecorder()
		s.StatusHandler().ServeHTTP(w, r)
		return w
	}

	w := ask("GET", "127.0.0.1:7380", "/")
	if w.Code != 200 || !strings.Contains(w.Body.String(), "<!doctype html>") {
		t.Errorf("page: %d %.80s", w.Code, w.Body)
	}
	if p := w.Header().Get("Content-Security-Policy"); !strings.Contains(p, "default-src 'none'") {
		t.Errorf("policy %q", p)
	}

	w = ask("GET", "localhost:7380", "/stats.json")
	var got Info
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Commands != 4 || got.Failed != 1 || got.Clients != 1 || got.DB.Commits != 2 || got.DB.Gets != 1 {
		t.Errorf("figures: %+v", got)
	}

	for _, bad := range []struct {
		method, host, path string
		want               int
	}{
		{"POST", "127.0.0.1:7380", "/stats.json", http.StatusMethodNotAllowed},
		{"DELETE", "127.0.0.1:7380", "/", http.StatusMethodNotAllowed},
		{"GET", "127.0.0.1:7380", "/other", http.StatusNotFound},
		// A name could belong to a web page that has been pointed at this
		// address to read the figures (DNS rebinding).
		{"GET", "page.example:7380", "/stats.json", http.StatusForbidden},
		{"GET", "", "/stats.json", http.StatusForbidden},
	} {
		if w := ask(bad.method, bad.host, bad.path); w.Code != bad.want {
			t.Errorf("%s %s%s: %d, want %d", bad.method, bad.host, bad.path, w.Code, bad.want)
		}
	}
	for _, host := range []string{"[::1]:7380", "[::1]", "10.0.0.5", "LOCALHOST"} {
		if w := ask("GET", host, "/stats.json"); w.Code != 200 {
			t.Errorf("host %s: %d", host, w.Code)
		}
	}
}
