package alist

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"path"
	"time"

	"alist-sync/internal/model"
)

const (
	mkdirEndpoint  = "/api/fs/mkdir"
	copyEndpoint   = "/api/fs/copy"
	removeEndpoint = "/api/fs/remove"
)

type Task struct {
	ID       string          `json:"id"`
	State    model.TaskState `json:"state"`
	Progress float64         `json:"progress"`
	Error    string          `json:"error"`
}

func (c *Client) Mkdir(ctx context.Context, p string) error {
	return c.call(ctx, http.MethodPost, mkdirEndpoint, map[string]string{"path": p}, nil, true)
}

func (c *Client) Copy(ctx context.Context, source, destinationDir string) (string, error) {
	var response struct {
		Tasks []Task `json:"tasks"`
	}
	body := map[string]any{
		"src_dir":   path.Dir(source),
		"dst_dir":   destinationDir,
		"names":     []string{path.Base(source)},
		"overwrite": true,
	}
	if err := c.call(ctx, http.MethodPost, copyEndpoint, body, &response, true); err != nil {
		return "", err
	}
	if len(response.Tasks) != 1 || response.Tasks[0].ID == "" {
		return "", &UncertainError{fmt.Errorf("copy response must contain exactly one task ID")}
	}
	return response.Tasks[0].ID, nil
}

func (c *Client) Remove(ctx context.Context, p string) error {
	body := map[string]any{"dir": path.Dir(p), "names": []string{path.Base(p)}}
	return c.call(ctx, http.MethodPost, removeEndpoint, body, nil, true)
}

func (c *Client) Task(ctx context.Context, id string) (Task, error) {
	endpoint := "/api/task/copy/info?tid=" + url.QueryEscape(id)
	for attempt := 0; ; attempt++ {
		var task Task
		err := c.call(ctx, http.MethodPost, endpoint, nil, &task, false)
		if attempt == readAttempts-1 || !retryRead(err) || ctx.Err() != nil {
			return task, err
		}
		backoff := time.Second << attempt
		slog.Warn("copy task query retry", "task", id, "error", err, "sleep_for", backoff)
		if err := c.wait(ctx, backoff); err != nil {
			return Task{}, err
		}
	}
}

func (c *Client) DeleteTask(ctx context.Context, id string) error {
	err := c.call(ctx, http.MethodPost, "/api/task/copy/delete?tid="+url.QueryEscape(id), nil, nil, true)
	if IsNotFound(err) {
		return nil
	}
	return err
}
