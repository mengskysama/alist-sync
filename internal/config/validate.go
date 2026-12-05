package config

import (
	"fmt"
	"net/url"
	"path"
	"regexp"
	"strings"
)

var jobIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`)

func NormalizeURL(rawURL string) string { return strings.TrimRight(rawURL, "/") }

func (c *Config) Validate() error {
	if c.Version != 1 {
		return fmt.Errorf("unsupported config version %d", c.Version)
	}
	if err := c.Alist.validate(); err != nil {
		return err
	}
	if c.State.Database == "" || c.State.Database == ":memory:" {
		return fmt.Errorf("state.database must be a persistent file")
	}
	ids := map[string]bool{}
	for _, j := range c.Jobs {
		if !jobIDPattern.MatchString(j.ID) || ids[j.ID] {
			return fmt.Errorf("invalid or duplicate job id %q", j.ID)
		}
		ids[j.ID] = true
		if err := j.validate(); err != nil {
			return err
		}
	}
	for i, a := range c.Jobs {
		for _, b := range c.Jobs[i+1:] {
			if Overlap(a.Destination.Root(), b.Destination.Root()) {
				return fmt.Errorf("destination scopes overlap: %s and %s", a.ID, b.ID)
			}
		}
	}
	return nil
}

func (a *Alist) validate() error {
	u, err := url.Parse(a.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("alist.url must be an http(s) URL without credentials/query/fragment")
	}
	a.URL = NormalizeURL(a.URL)
	if a.RequestTimeout <= 0 {
		return fmt.Errorf("request_timeout must be > 0")
	}
	if a.Concurrency < 1 || a.Concurrency > 32 {
		return fmt.Errorf("alist.concurrency must be 1..32")
	}
	return nil
}

func (j Job) validate() error {
	for _, endpoint := range []Endpoint{j.Source, j.Destination} {
		if err := endpoint.validate(j.ID); err != nil {
			return err
		}
	}
	if Overlap(j.Source.Root(), j.Destination.Root()) {
		return fmt.Errorf("job %s: source/destination overlap", j.ID)
	}
	if j.Compare != CompareMtime && j.Compare != CompareSizeMtime {
		return fmt.Errorf("job %s: unknown compare %q", j.ID, j.Compare)
	}
	if err := j.DeletePolicy.validate(); err != nil {
		return err
	}
	if j.MinAge < 0 {
		return fmt.Errorf("job %s: min_age must be >= 0", j.ID)
	}
	if _, err := ParseCron(j.Cron); err != nil {
		return fmt.Errorf("job %s: %w", j.ID, err)
	}
	if j.PollInterval <= 0 || j.MaxAttempts < 1 {
		return fmt.Errorf("job %s: invalid poll_interval/max_attempts", j.ID)
	}
	if err := validatePatterns(j.Include); err != nil {
		return err
	}
	return validatePatterns(j.Exclude)
}

func (e Endpoint) validate(jobID string) error {
	if e.ListInterval < 0 {
		return fmt.Errorf("job %s: endpoint list_interval must be >= 0", jobID)
	}
	if e.ListPageSize <= 0 {
		return fmt.Errorf("job %s: endpoint list_page_size must be > 0", jobID)
	}
	if !strings.HasPrefix(e.Mount, "/") || strings.Contains(e.Mount, "\\") || strings.Contains(e.Path, "\\") {
		return fmt.Errorf("job %s: invalid endpoint", jobID)
	}
	for _, p := range []string{e.Mount, e.Path} {
		for seg := range strings.SplitSeq(p, "/") {
			if seg == ".." || seg == "." {
				return fmt.Errorf("job %s: dot path segments are forbidden", jobID)
			}
		}
	}
	return nil
}

func (p DeletePolicy) validate() error {
	switch p.Mode {
	case DeleteKeep, DeleteImmediate:
		if p.DelayDays != 0 {
			return fmt.Errorf("delay_days only applies to delayed mode")
		}
	case DeleteDelayed:
		if p.DelayDays < 1 || p.DelayDays > 36500 {
			return fmt.Errorf("delay_days must be 1..36500")
		}
	default:
		return fmt.Errorf("invalid delete_policy.mode %q", p.Mode)
	}
	return nil
}

func validatePatterns(patterns []string) error {
	for _, pattern := range patterns {
		if strings.HasPrefix(pattern, "/") || strings.Contains(pattern, "\\") {
			return fmt.Errorf("patterns must use relative slash paths")
		}
		for seg := range strings.SplitSeq(pattern, "/") {
			if seg == ".." {
				return fmt.Errorf("invalid glob %q", pattern)
			}
			if seg == "**" {
				continue
			}
			if _, err := path.Match(seg, ""); err != nil {
				return err
			}
		}
	}
	return nil
}
