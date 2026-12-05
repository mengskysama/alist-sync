package config

import (
	"fmt"
	"time"

	"github.com/robfig/cron/v3"
)

const DefaultCron = "0 */6 * * *"

// Cron wraps a parsed standard 5-field cron expression (including descriptors such as @weekly and @every).
type Cron struct {
	sched cron.Schedule
}

func ParseCron(expr string) (Cron, error) {
	sched, err := cron.ParseStandard(expr)
	if err != nil {
		return Cron{}, fmt.Errorf("invalid cron %q: %w", expr, err)
	}
	// Verify at least one calendar date can ever match (rejects e.g. "0 0 31 2 *").
	if sched.Next(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)).IsZero() {
		return Cron{}, fmt.Errorf("invalid cron %q: schedule never matches any date", expr)
	}
	return Cron{sched: sched}, nil
}

// Next returns the next activation time strictly after after, in after's timezone.
func (c Cron) Next(after time.Time) time.Time {
	return c.sched.Next(after)
}
