package alist

import (
	"context"
	"net/http"
	"sync"
	"time"

	"alist-sync/internal/config"
)

type Client struct {
	cfg  config.Alist
	http *http.Client

	authMu  sync.RWMutex
	token   string
	session uint64

	listMu    sync.Mutex
	listGates map[string]chan struct{}
	wait      func(context.Context, time.Duration) error
}

func New(cfg config.Alist) *Client {
	cfg.URL = config.NormalizeURL(cfg.URL)
	return &Client{
		cfg: cfg,
		http: &http.Client{
			Timeout: cfg.RequestTimeout.Value(),
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		listGates: make(map[string]chan struct{}),
		wait:      Wait,
	}
}

func (c *Client) Concurrency() int { return max(1, c.cfg.Concurrency) }
func (c *Client) Instance() string { return c.cfg.URL }
