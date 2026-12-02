package alist

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"path"
	"strings"
	"time"

	"alist-sync/internal/config"
	"alist-sync/internal/model"
)

// Reader binds directory operations to an endpoint's list settings, sharing its mount gate across jobs.
type Reader struct {
	client   *Client
	gate     chan struct{}
	interval time.Duration
	pageSize int
	mount    string
}

func (c *Client) Reader(endpoint config.Endpoint) *Reader {
	c.listMu.Lock()
	defer c.listMu.Unlock()
	key := path.Clean(endpoint.Mount)
	gate := c.listGates[key]
	if gate == nil {
		gate = make(chan struct{}, 1)
		c.listGates[key] = gate
	}
	pageSize := endpoint.ListPageSize
	if pageSize <= 0 {
		pageSize = config.DefaultListPageSize
	}
	return &Reader{client: c, gate: gate, interval: endpoint.ListInterval.Value(), pageSize: pageSize, mount: key}
}

type listPage struct {
	Content []model.Object `json:"content"`
	Total   int            `json:"total"`
	HasMore bool           `json:"has_more"`
}

func (r *Reader) List(ctx context.Context, dir string) ([]model.Object, error) {
	started := time.Now()
	var all []model.Object
	var expected int
	seen := map[string]bool{}
	for page := 1; ; page++ {
		response, err := r.readPage(ctx, dir, page)
		if err != nil {
			return nil, err
		}
		if page == 1 {
			expected = response.Total
		}
		if expected != response.Total {
			return nil, fmt.Errorf("list %s changed while paginating", dir)
		}
		for _, o := range response.Content {
			if o.Name == "" || o.Name == "." || o.Name == ".." || strings.Contains(o.Name, "/") {
				return nil, fmt.Errorf("invalid child name in %s", dir)
			}
			if seen[o.Name] {
				return nil, fmt.Errorf("ambiguous duplicate name %q in %s", o.Name, dir)
			}
			if o.Size < 0 && !o.IsDir {
				return nil, fmt.Errorf("negative file size in %s", dir)
			}
			seen[o.Name] = true
			all = append(all, o)
		}

		if len(all) > expected {
			return nil, fmt.Errorf("list %s count exceeds reported total", dir)
		}
		if !response.HasMore && len(all) == expected {
			slog.Info("directory listing finished", "mount", r.mount, "path", dir, "entries", len(all), "pages", page, "duration", time.Since(started), "list_interval", r.interval)
			return all, nil
		}
		if len(response.Content) == 0 {
			return nil, fmt.Errorf("incomplete pagination in %s", dir)
		}
	}
}

func (r *Reader) readPage(ctx context.Context, dir string, page int) (listPage, error) {
	for attempt := 0; ; attempt++ {
		response, err := r.listPage(ctx, dir, page, page == 1)
		if err == nil {
			return response, nil
		}
		if ctx.Err() != nil {
			return listPage{}, ctx.Err()
		}
		if attempt == readAttempts-1 || !retryRead(err) {
			return listPage{}, fmt.Errorf("list %s page %d: %w", dir, page, err)
		}
		backoff := time.Second << attempt
		slog.Warn("list retry backoff", "mount", r.mount, "path", dir, "page", page, "attempt", attempt+1, "sleep_for", backoff.String(), "error", err)
		if err := r.client.wait(ctx, backoff); err != nil {
			return listPage{}, err
		}
	}
}

func (r *Reader) listPage(ctx context.Context, dir string, page int, refresh bool) (result listPage, err error) {
	select {
	case r.gate <- struct{}{}:
	case <-ctx.Done():
		return result, ctx.Err()
	}
	started := time.Now()
	slog.Debug("list request started", "mount", r.mount, "path", dir, "page", page, "per_page", r.pageSize, "refresh", refresh, "list_interval", r.interval)
	defer func() {
		apiDuration := time.Since(started)
		if err != nil {
			slog.Warn("list request finished", "mount", r.mount, "path", dir, "page", page, "api_duration", apiDuration, "sleep_for", r.interval.String(), "error", err)
		} else {
			slog.Info("list request finished", "mount", r.mount, "path", dir, "page", page, "entries", len(result.Content), "total", result.Total, "api_duration", apiDuration, "sleep_for", r.interval.String())
		}
		var waitErr error
		if r.interval > 0 {
			waitErr = r.client.wait(ctx, r.interval)
		}
		<-r.gate
		if waitErr != nil {
			slog.Info("list wait canceled", "mount", r.mount, "path", dir, "page", page, "sleep_for", r.interval.String(), "error", waitErr)
			err = waitErr
		}
	}()
	body := map[string]any{"path": dir, "password": "", "page": page, "per_page": r.pageSize, "refresh": refresh}
	err = r.client.call(ctx, http.MethodPost, "/api/fs/list", body, &result, false)
	return
}

// Find walks from an accessible ancestor. An API error is never interpreted as absence.
func (r *Reader) Find(ctx context.Context, p string) (*model.Object, error) {
	p = path.Clean(p)
	if p == "/" {
		return &model.Object{Name: "/", IsDir: true}, nil
	}
	parent := path.Dir(p)
	if parent != "/" {
		obj, err := r.Find(ctx, parent)
		if err != nil || obj == nil {
			return nil, err
		}
		if !obj.IsDir {
			return nil, fmt.Errorf("ancestor %s is not a directory", parent)
		}
	}
	return r.InDirectory(ctx, parent, path.Base(p))
}

// FindInParent confirms that the containing directory is accessible before reporting absence.
func (r *Reader) FindInParent(ctx context.Context, p string) (*model.Object, error) {
	parent := path.Dir(p)
	dir, err := r.Find(ctx, parent)
	if err != nil {
		return nil, err
	}
	if dir == nil || !dir.IsDir {
		return nil, fmt.Errorf("parent directory %s is unavailable", parent)
	}
	return r.InDirectory(ctx, parent, path.Base(p))
}

// InDirectory refreshes one known accessible parent, avoiding a full ancestor walk.
func (r *Reader) InDirectory(ctx context.Context, dir, name string) (*model.Object, error) {
	objects, err := r.List(ctx, dir)
	if err != nil {
		return nil, err
	}
	for _, o := range objects {
		if o.Name == name {
			return &o, nil
		}
	}
	return nil, nil
}
