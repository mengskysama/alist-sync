package alist

import (
	"context"
	"errors"
	"net/http"
	"time"
)

const readAttempts = 3

func Wait(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func Backoff(base, limit time.Duration, retries int) time.Duration {
	delay := min(base, limit)
	for i := 0; i < retries && delay < limit; i++ {
		delay += min(delay, limit-delay)
	}
	return delay
}

func retryRead(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	var api *APIError
	return !errors.As(err, &api) || api.Code == http.StatusTooManyRequests || api.Code >= 500
}
