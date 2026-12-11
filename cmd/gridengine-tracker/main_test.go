package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

const sample = "../../internal/gridengine/testdata/accounting-8.1.9.txt"

type server struct {
	*httptest.Server
	mu     sync.Mutex
	status int
	paths  map[string]int
	events []map[string]any
}

func newServer(t *testing.T) *server {
	t.Helper()
	s := &server{status: http.StatusOK, paths: map[string]int{}}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.status != http.StatusOK {
			w.WriteHeader(s.status)
			return
		}
		var e map[string]any
		if err := json.NewDecoder(r.Body).Decode(&e); err != nil {
			t.Error(err)
		}
		if user, pass, ok := r.BasicAuth(); r.Header.Get("Authorization") == "" || (ok && user+pass == "") {
			t.Error("request has no credentials")
		}
		s.paths[r.Method+" "+r.URL.Path]++
		s.events = append(s.events, e)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(s.Close)
	return s
}

func invoke(t *testing.T, dir, url string, extra ...string) (string, error) {
	t.Helper()
	config := filepath.Join(dir, "config.json")
	if err := os.WriteFile(config, []byte(`{
		"groupBy": ["project", "group"],
		"allocations": {"proj1": "proj1-onprem", "lab": "lab-onprem"},
		"defaultSku": "cpu-core-hour",
		"cluster": "test"
	}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := newCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs(append([]string{
		"--accounting", sample, "--since", "2026-01-01", "--config", config,
		"--state-file", filepath.Join(dir, "state.db"), "--org", "example", "--api-server", url,
	}, extra...))
	err := cmd.Execute()
	return out.String(), err
}

func TestEndToEnd(t *testing.T) {
	t.Setenv("PW_API_KEY", "test-key")
	s, dir := newServer(t), t.TempDir()

	out, err := invoke(t, dir, s.URL)
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	want := map[string]int{
		"POST /api/organizations/example/allocations/proj1-onprem/usage": 1,
		"POST /api/organizations/example/allocations/lab-onprem/usage":   2,
	}
	for path, n := range want {
		if s.paths[path] != n {
			t.Errorf("%s: %d requests, want %d (all: %v)", path, s.paths[path], n, s.paths)
		}
	}
	if len(s.events) != 3 || !strings.Contains(out, "3 jobs have no allocation") {
		t.Errorf("%d events posted\n%s", len(s.events), out)
	}

	if out, err = invoke(t, dir, s.URL); err != nil || len(s.events) != 3 {
		t.Errorf("second run posted again: %d events, %v\n%s", len(s.events), err, out)
	}
}

func TestDryRunPostsNothing(t *testing.T) {
	t.Setenv("PW_API_KEY", "")
	s, dir := newServer(t), t.TempDir()
	out, err := invoke(t, dir, s.URL, "--dry-run")
	if err != nil {
		t.Fatal(err)
	}
	if len(s.events) != 0 || !strings.Contains(out, "lab-onprem, cpu-core-hour") {
		t.Errorf("unexpected dry run:\n%s", out)
	}
	if _, err := os.Stat(filepath.Join(dir, "state.db")); err == nil {
		t.Error("dry run created a state file")
	}
}

func TestServerErrors(t *testing.T) {
	t.Setenv("PW_API_KEY", "test-key")
	for _, tc := range []struct {
		status    int
		recovered int // events posted by the next run
	}{
		{http.StatusNotFound, 3},   // certain: tried again
		{http.StatusBadGateway, 0}, // uncertain: left for a person to check
		{http.StatusForbidden, 3},
	} {
		s, dir := newServer(t), t.TempDir()
		s.status = tc.status
		if _, err := invoke(t, dir, s.URL); err == nil {
			t.Errorf("%d: expected an error", tc.status)
		}
		s.status = http.StatusOK
		_, _ = invoke(t, dir, s.URL)
		if len(s.events) != tc.recovered {
			t.Errorf("%d: next run posted %d events, want %d", tc.status, len(s.events), tc.recovered)
		}
	}
}

func TestUnreachableServerIsRetried(t *testing.T) {
	t.Setenv("PW_API_KEY", "test-key")
	s, dir := newServer(t), t.TempDir()
	if _, err := invoke(t, dir, "http://127.0.0.1:1"); err == nil {
		t.Error("expected an error")
	}
	if _, err := invoke(t, dir, s.URL); err != nil || len(s.events) != 3 {
		t.Errorf("next run posted %d events, %v", len(s.events), err)
	}
}
