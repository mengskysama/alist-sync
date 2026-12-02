package alist

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
)

func (c *Client) Authenticate(ctx context.Context) error {
	if token := os.Getenv(c.cfg.TokenEnv); token != "" {
		c.authMu.Lock()
		c.token = token
		c.session++
		c.authMu.Unlock()
		return c.request(ctx, http.MethodGet, "/api/me", nil, nil, false, token)
	}
	c.authMu.Lock()
	defer c.authMu.Unlock()
	return c.login(ctx)
}

// login is called with authMu held so concurrent 401s share a refreshed session.
func (c *Client) login(ctx context.Context) error {
	username, password := os.Getenv(c.cfg.UsernameEnv), os.Getenv(c.cfg.PasswordEnv)
	if username == "" || password == "" {
		return fmt.Errorf("set %s, or %s and %s", c.cfg.TokenEnv, c.cfg.UsernameEnv, c.cfg.PasswordEnv)
	}
	var response struct {
		Token string `json:"token"`
	}
	credentials := map[string]string{"username": username, "password": password}
	if err := c.request(ctx, http.MethodPost, "/api/auth/login", credentials, &response, false, ""); err != nil {
		return err
	}
	if response.Token == "" {
		return fmt.Errorf("login returned no token")
	}
	c.token = response.Token
	c.session++
	return nil
}

func (c *Client) call(ctx context.Context, method, endpoint string, body, out any, write bool) error {
	c.authMu.RLock()
	token, session := c.token, c.session
	c.authMu.RUnlock()

	err := c.request(ctx, method, endpoint, body, out, write, token)
	if !IsUnauthorized(err) || !c.canRefreshLogin() {
		return err
	}

	token, loginErr := c.refreshLogin(ctx, session)
	if loginErr != nil {
		return errors.Join(err, fmt.Errorf("refresh AList login: %w", loginErr))
	}
	return c.request(ctx, method, endpoint, body, out, write, token)
}

func (c *Client) canRefreshLogin() bool {
	return os.Getenv(c.cfg.TokenEnv) == "" &&
		os.Getenv(c.cfg.UsernameEnv) != "" &&
		os.Getenv(c.cfg.PasswordEnv) != ""
}

func (c *Client) refreshLogin(ctx context.Context, rejectedSession uint64) (string, error) {
	c.authMu.Lock()
	defer c.authMu.Unlock()
	if c.session == rejectedSession {
		if err := c.login(ctx); err != nil {
			return "", err
		}
	}
	return c.token, nil
}
