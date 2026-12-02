package alist

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"alist-sync/internal/config"
	"alist-sync/internal/model"
)

func TestGetWithoutBodyPreservesHTTPErrorMessage(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.ContentLength != 0 || r.Header.Get("Content-Type") != "" {
			t.Errorf("unexpected request body: method=%s, length=%d, content-type=%q", r.Method, r.ContentLength, r.Header.Get("Content-Type"))
		}
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(map[string]any{"code": 400, "message": "details from AList"})
	}))
	defer server.Close()
	t.Setenv("TEST_ALIST_TOKEN", "static-token")
	client := New(config.Alist{URL: server.URL, TokenEnv: "TEST_ALIST_TOKEN"})
	err := client.Authenticate(context.Background())
	var api *APIError
	if !errors.As(err, &api) || api.Code != 400 || api.Message != "details from AList" {
		t.Fatalf("server details lost: %v", err)
	}
}

func TestTaskQueryRetriesTransientErrors(t *testing.T) {
	var queries atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch queries.Add(1) {
		case 1:
			http.Error(w, "transient proxy failure", http.StatusBadGateway)
		case 2:
			json.NewEncoder(w).Encode(map[string]any{"code": 429, "message": "rate limited"})
		default:
			json.NewEncoder(w).Encode(map[string]any{"code": 200, "data": Task{ID: "test", State: 2}})
		}
	}))
	defer server.Close()
	client := New(config.Alist{URL: server.URL})
	var waits []time.Duration
	client.wait = func(_ context.Context, delay time.Duration) error {
		waits = append(waits, delay)
		return nil
	}
	task, err := client.Task(context.Background(), "test")
	if err != nil || task.State != 2 || queries.Load() != 3 || !slices.Equal(waits, []time.Duration{time.Second, 2 * time.Second}) {
		t.Fatalf("unexpected task polling: task=%+v, error=%v, waits=%v", task, err, waits)
	}
}

func TestWriteSeparatesKnownRejectionFromUnknownResult(t *testing.T) {
	for _, tt := range []struct {
		message   string
		uncertain bool
	}{
		{"file exists", false},
		{"connection to driver lost", true},
	} {
		t.Run(tt.message, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				json.NewEncoder(w).Encode(map[string]any{"code": 500, "message": tt.message})
			}))
			defer server.Close()
			client := New(config.Alist{URL: server.URL})
			err := client.Mkdir(context.Background(), "/dir")
			var api *APIError
			var unknown *UncertainError
			if !errors.As(err, &api) || api.Message != tt.message || errors.As(err, &unknown) != tt.uncertain {
				t.Fatalf("unexpected write error: %v", err)
			}
		})
	}
}

func TestConcurrentUnauthorizedRequestsShareLoginRefresh(t *testing.T) {
	const workers = 3
	var logins, expired, accepted atomic.Int32
	expiredRequests := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/auth/login":
			token := fmt.Sprintf("session-%d", logins.Add(1))
			json.NewEncoder(w).Encode(map[string]any{"code": 200, "data": map[string]string{"token": token}})
		case r.Header.Get("Authorization") == "session-1":
			if expired.Add(1) == workers {
				close(expiredRequests)
			}
			select {
			case <-expiredRequests:
			case <-r.Context().Done():
				return
			}
			json.NewEncoder(w).Encode(map[string]any{"code": 401, "message": "login expired"})
		default:
			accepted.Add(1)
			json.NewEncoder(w).Encode(map[string]any{"code": 200})
		}
	}))
	defer server.Close()
	t.Setenv("TEST_ALIST_LOGIN_TOKEN", "")
	t.Setenv("TEST_ALIST_LOGIN_NAME", "user")
	t.Setenv("TEST_ALIST_LOGIN_PASSWORD", "example-password")
	client := New(config.Alist{URL: server.URL, TokenEnv: "TEST_ALIST_LOGIN_TOKEN", UsernameEnv: "TEST_ALIST_LOGIN_NAME", PasswordEnv: "TEST_ALIST_LOGIN_PASSWORD"})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Authenticate(ctx); err != nil {
		t.Fatal(err)
	}
	results := make(chan error, workers)
	for i := range workers {
		go func() { results <- client.Mkdir(ctx, fmt.Sprintf("/dir-%d", i)) }()
	}
	for range workers {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if logins.Load() != 2 || accepted.Load() != workers {
		t.Fatalf("concurrent writes did not share one refresh: logins=%d, accepted=%d", logins.Load(), accepted.Load())
	}
}

func TestPaginationSubpathAuthenticationAndListInterval(t *testing.T) {
	var waits []time.Duration
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/alist/api/fs/list" {
			t.Errorf("lost base URL path: %s", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "token" || r.Header.Get("Client-Id") != "test" {
			t.Error("authentication headers missing")
		}
		var request struct {
			Page    int  `json:"page"`
			PerPage int  `json:"per_page"`
			Refresh bool `json:"refresh"`
		}
		json.NewDecoder(r.Body).Decode(&request)
		if request.PerPage != 1000 {
			t.Errorf("per_page=%d, want 1000", request.PerPage)
		}
		if request.Refresh != (request.Page == 1) {
			t.Error("refresh only first page")
		}
		requests++
		count := 500
		if request.Page == 2 {
			count = 1
		}
		objects := make([]model.Object, count)
		for i := range objects {
			objects[i].Name = fmt.Sprintf("file-%d", (request.Page-1)*500+i)
		}
		json.NewEncoder(w).Encode(map[string]any{"code": 200, "data": map[string]any{"content": objects, "total": 501, "has_more": request.Page == 1}})
	}))
	defer server.Close()
	c := New(config.Alist{URL: server.URL + "/alist", ClientID: "test", RequestTimeout: config.Duration(time.Second)})
	c.token = "token"
	c.wait = func(_ context.Context, d time.Duration) error { waits = append(waits, d); return nil }
	objects, err := c.Reader(config.Endpoint{Mount: "/storage", ListInterval: config.Duration(time.Second)}).List(context.Background(), "/src")
	if err != nil {
		t.Fatal(err)
	}
	if len(objects) != 501 || requests != 2 || len(waits) != 2 || waits[0] != time.Second || waits[1] != time.Second {
		t.Fatalf("pagination/throttle mismatch: files=%d requests=%d waits=%v", len(objects), requests, waits)
	}
}

func TestEndpointListPageSizes(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Path    string `json:"path"`
			PerPage int    `json:"per_page"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		want := map[string]int{"/storage/src": 250, "/storage/dst": 750}
		if request.PerPage != want[request.Path] {
			t.Errorf("path %s: per_page=%d, want %d", request.Path, request.PerPage, want[request.Path])
		}
		fmt.Fprint(w, `{"code":200,"data":{"content":[],"total":0}}`)
	}))
	defer server.Close()

	client := New(config.Alist{URL: server.URL})
	endpoints := []config.Endpoint{
		{Mount: "/storage", Path: "/src", ListPageSize: 250},
		{Mount: "/storage", Path: "/dst", ListPageSize: 750},
	}
	for _, endpoint := range endpoints {
		if _, err := client.Reader(endpoint).List(context.Background(), endpoint.Root()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestBusinessFailureStillWaits(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, `{"code":403,"message":"denied"}`) }))
	defer server.Close()
	c := New(config.Alist{URL: server.URL})
	waits := 0
	c.wait = func(context.Context, time.Duration) error { waits++; return nil }
	if _, err := c.Reader(config.Endpoint{Mount: "/storage", ListInterval: config.Duration(time.Second)}).List(context.Background(), "/src"); err == nil {
		t.Fatal("HTTP 200 business failure ignored")
	}
	if waits != 1 {
		t.Fatalf("failed list did not wait: %d", waits)
	}
}

func TestSharedListGateAndCancellation(t *testing.T) {
	var mu sync.Mutex
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests++
		mu.Unlock()
		fmt.Fprint(w, `{"code":200,"data":{"content":[],"total":0}}`)
	}))
	defer server.Close()
	c := New(config.Alist{URL: server.URL})
	entered := make(chan struct{})
	release := make(chan struct{})
	c.wait = func(ctx context.Context, _ time.Duration) error {
		select {
		case entered <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	first := make(chan error, 1)
	go func() {
		_, err := c.Reader(config.Endpoint{Mount: "/storage", ListInterval: config.Duration(time.Second)}).List(context.Background(), "/a")
		first <- err
	}()
	<-entered
	ctx, cancel := context.WithCancel(context.Background())
	second := make(chan error, 1)
	go func() {
		_, err := c.Reader(config.Endpoint{Mount: "/storage", ListInterval: config.Duration(time.Second)}).List(ctx, "/b")
		second <- err
	}()
	cancel()
	if err := <-second; err != context.Canceled {
		t.Fatalf("waiting caller not canceled: %v", err)
	}
	mu.Lock()
	n := requests
	mu.Unlock()
	if n != 1 {
		t.Fatalf("list gate bypassed: %d requests", n)
	}
	close(release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
}

func TestZeroIntervalNeverCallsWait(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"code":200,"data":{"content":[{"name":"file","size":1}],"total":1}}`)
	}))
	defer server.Close()
	c := New(config.Alist{URL: server.URL})
	c.wait = func(context.Context, time.Duration) error { t.Error("zero-interval reader must not sleep"); return nil }
	reader := c.Reader(config.Endpoint{Mount: "/nas", ListInterval: 0})
	if _, err := reader.List(context.Background(), "/nas"); err != nil {
		t.Fatal(err)
	}
	if o, err := reader.Find(context.Background(), "/file"); err != nil || o == nil {
		t.Fatalf("zero interval not propagated through Find: %v", err)
	}
	if o, err := reader.InDirectory(context.Background(), "/nas", "file"); err != nil || o == nil {
		t.Fatalf("zero interval not propagated through InDirectory: %v", err)
	}
}

func TestDestinationSleepDoesNotBlockSource(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"code":200,"data":{"content":[],"total":0}}`)
	}))
	defer server.Close()
	c := New(config.Alist{URL: server.URL})
	sleeping := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	c.wait = func(ctx context.Context, d time.Duration) error {
		if d != 10*time.Second {
			t.Errorf("unexpected endpoint interval %v", d)
		}
		close(sleeping)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	destination := c.Reader(config.Endpoint{Mount: "/115", ListInterval: config.Duration(10 * time.Second)})
	go func() { _, err := destination.List(context.Background(), "/115/backup"); done <- err }()
	<-sleeping
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := c.Reader(config.Endpoint{Mount: "/nas", ListInterval: 0}).List(ctx, "/nas/source"); err != nil {
		t.Fatalf("source was blocked by destination throttle: %v", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestListLogsExposeDirectoryAndConfiguredWait(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"code":200,"data":{"content":[],"total":0}}`)
	}))
	defer server.Close()
	previous := slog.Default()
	defer slog.SetDefault(previous)
	c := New(config.Alist{URL: server.URL})
	c.wait = func(context.Context, time.Duration) error { return nil }
	reader := c.Reader(config.Endpoint{Mount: "/115", ListInterval: config.Duration(5 * time.Second)})
	for _, level := range []slog.Level{slog.LevelInfo, slog.LevelDebug} {
		t.Run(level.String(), func(t *testing.T) {
			var logs bytes.Buffer
			slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: level})))
			if _, err := reader.List(context.Background(), "/115/backup"); err != nil {
				t.Fatal(err)
			}
			var requestStarted, requestFinished, listingFinished bool
			for line := range bytes.SplitSeq(bytes.TrimSpace(logs.Bytes()), []byte("\n")) {
				var record map[string]any
				if err := json.Unmarshal(line, &record); err != nil {
					t.Fatal(err)
				}
				switch record["msg"] {
				case "list request started":
					requestStarted = true
					if record["level"] != "DEBUG" {
						t.Fatalf("unexpected start log level: %v", record)
					}
				case "list request finished":
					requestFinished = true
					if record["path"] != "/115/backup" || record["sleep_for"] != "5s" || record["page"] != float64(1) || record["api_duration"] == nil {
						t.Fatalf("incomplete list log: %v", record)
					}
				case "directory listing finished":
					listingFinished = true
				}
			}
			if requestStarted != (level == slog.LevelDebug) || !requestFinished || !listingFinished {
				t.Fatalf("unexpected list logs at %v: %s", level, logs.String())
			}
		})
	}
}

func TestListRejectsCorruptedPagination(t *testing.T) {
	cases := []struct {
		name    string
		handler func(page int) map[string]any
	}{
		{
			name: "total changed mid-pagination",
			handler: func(page int) map[string]any {
				if page == 1 {
					return map[string]any{"content": []model.Object{{Name: "a"}}, "total": 2, "has_more": true}
				}
				return map[string]any{"content": []model.Object{{Name: "b"}}, "total": 3, "has_more": false}
			},
		},
		{
			name: "duplicate name",
			handler: func(page int) map[string]any {
				return map[string]any{"content": []model.Object{{Name: "dup"}, {Name: "dup"}}, "total": 2, "has_more": false}
			},
		},
		{
			name: "empty page before total reached",
			handler: func(page int) map[string]any {
				if page == 1 {
					return map[string]any{"content": []model.Object{{Name: "a"}}, "total": 2, "has_more": true}
				}
				return map[string]any{"content": []model.Object{}, "total": 2, "has_more": false}
			},
		},
		{
			name: "invalid child name with slash",
			handler: func(page int) map[string]any {
				return map[string]any{"content": []model.Object{{Name: "bad/name"}}, "total": 1, "has_more": false}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct {
					Page int `json:"page"`
				}
				_ = json.NewDecoder(r.Body).Decode(&req)
				_ = json.NewEncoder(w).Encode(map[string]any{"code": 200, "data": tc.handler(req.Page)})
			}))
			defer server.Close()

			c := New(config.Alist{URL: server.URL})
			if _, err := c.Reader(config.Endpoint{Mount: "/src", ListInterval: 0}).List(context.Background(), "/src"); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}
