package alist

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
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

// UncertainError wraps a write failure whose remote outcome could not be confirmed
// (mapped to CLI exit code 2).
type UncertainError struct{ Err error }

func (e *UncertainError) Error() string        { return "remote write result unknown: " + e.Err.Error() }
func (e *UncertainError) Unwrap() error        { return e.Err }
func (e *UncertainError) NeedsAttention() bool { return true }

func (c *Client) request(ctx context.Context, method, endpoint string, body, out any, write bool, token string) error {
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
		return markUncertain(err, write)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 32<<10))
		_ = resp.Body.Close()
	}()
	return decodeResponse(resp, endpoint, out, write)
}

func decodeResponse(resp *http.Response, endpoint string, out any, write bool) error {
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
		return markUncertain(&APIError{Code: resp.StatusCode, Message: message}, write && resp.StatusCode >= 500)
	}
	if decodeErr != nil {
		return markUncertain(fmt.Errorf("decode AList response: %w", decodeErr), write)
	}
	if envelope.Code != http.StatusOK {
		unknown := write && envelope.Code >= 500 && !rejectedWrite(endpoint, envelope.Code, envelope.Message)
		return markUncertain(&APIError{Code: envelope.Code, Message: envelope.Message}, unknown)
	}
	if out != nil {
		if err := json.Unmarshal(envelope.Data, out); err != nil {
			return markUncertain(err, write)
		}
	}
	return nil
}

func markUncertain(err error, unknown bool) error {
	if unknown {
		return &UncertainError{Err: err}
	}
	return err
}

// AList reports some pre-write rejections in HTTP 200 responses with code 500.
func rejectedWrite(endpoint string, code int, message string) bool {
	if code != http.StatusInternalServerError {
		return false
	}
	switch endpoint {
	case mkdirEndpoint:
		return message == "file exists" ||
			strings.HasPrefix(message, "failed get storage:") ||
			strings.HasPrefix(message, "failed to check if dir exists:")
	case copyEndpoint:
		return strings.HasPrefix(message, "failed get src storage:") ||
			strings.HasPrefix(message, "failed get dst storage:") ||
			strings.HasPrefix(message, "failed to get src object:")
	case removeEndpoint:
		return strings.HasPrefix(message, "failed get storage:") ||
			strings.HasPrefix(message, "failed to get object:")
	default:
		return false
	}
}
