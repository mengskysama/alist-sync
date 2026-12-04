package alist

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
)

type APIError struct {
	Code    int
	Message string
}

func (e *APIError) Error() string { return fmt.Sprintf("AList code %d: %s", e.Code, e.Message) }

func IsNotFound(err error) bool {
	var api *APIError
	return errors.As(err, &api) && api.Code == http.StatusNotFound
}

func IsUnauthorized(err error) bool {
	var api *APIError
	return errors.As(err, &api) && api.Code == http.StatusUnauthorized
}

func (c *Client) request(ctx context.Context, method, endpoint string, body, out any, token string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var payload io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return err
		}
		payload = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.cfg.URL+endpoint, payload)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Client-Id", c.cfg.ClientID)
	if token != "" {
		req.Header.Set("Authorization", token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 32<<10))
		_ = resp.Body.Close()
	}()
	return decodeResponse(resp, out)
}

func decodeResponse(resp *http.Response, out any) error {
	var envelope struct {
		Code    int             `json:"code"`
		Message string          `json:"message"`
		Data    json.RawMessage `json:"data"`
	}
	decodeErr := json.NewDecoder(io.LimitReader(resp.Body, 32<<20)).Decode(&envelope)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		message := http.StatusText(resp.StatusCode)
		if decodeErr == nil && envelope.Message != "" {
			message = envelope.Message
		}
		return &APIError{Code: resp.StatusCode, Message: message}
	}
	if decodeErr != nil {
		return fmt.Errorf("decode AList response: %w", decodeErr)
	}
	if envelope.Code != http.StatusOK {
		return &APIError{Code: envelope.Code, Message: envelope.Message}
	}
	if out != nil {
		return json.Unmarshal(envelope.Data, out)
	}
	return nil
}
