package config

import (
	"fmt"
	"math"
	"path"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type Duration time.Duration

func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	if n.Tag != "!!str" {
		return fmt.Errorf("duration must be a string such as 1s, 6h, or 1d")
	}
	v, err := parseDuration(n.Value)
	*d = Duration(v)
	return err
}

// parseDuration extends time.ParseDuration with a leading day unit such as "1d" or "2d12h".
func parseDuration(s string) (time.Duration, error) {
	if !strings.Contains(s, "d") {
		return time.ParseDuration(s)
	}
	neg := false
	rest := s
	if strings.HasPrefix(rest, "-") {
		neg = true
		rest = rest[1:]
	} else if strings.HasPrefix(rest, "+") {
		rest = rest[1:]
	}
	daysPart, rem, ok := strings.Cut(rest, "d")
	if !ok || daysPart == "" || strings.Contains(rem, "d") {
		return 0, fmt.Errorf("invalid duration %q", s)
	}
	days, err := strconv.ParseInt(daysPart, 10, 64)
	if err != nil || days < 0 {
		return 0, fmt.Errorf("invalid duration %q", s)
	}
	const day = 24 * time.Hour
	if days > math.MaxInt64/int64(day) {
		return 0, fmt.Errorf("duration %q overflows", s)
	}
	total := time.Duration(days) * day
	if rem != "" {
		extra, err := time.ParseDuration(rem)
		if err != nil || extra < 0 {
			return 0, fmt.Errorf("invalid duration %q", s)
		}
		if int64(extra) > math.MaxInt64-int64(total) {
			return 0, fmt.Errorf("duration %q overflows", s)
		}
		total += extra
	}
	if neg {
		total = -total
	}
	return total, nil
}
func (d Duration) MarshalJSON() ([]byte, error) {
	return fmt.Appendf(nil, "%q", time.Duration(d).String()), nil
}
func (d Duration) Value() time.Duration { return time.Duration(d) }

const (
	DefaultListPageSize = 1000

	CompareSizeMtime = "size_mtime"
	CompareMtime     = "mtime"

	DeleteKeep      = "keep"
	DeleteImmediate = "immediate"
	DeleteDelayed   = "delayed"
)

type Endpoint struct {
	Mount        string   `yaml:"mount" json:"mount"`
	Path         string   `yaml:"path" json:"path"`
	ListInterval Duration `yaml:"list_interval" json:"list_interval"`
	ListPageSize int      `yaml:"list_page_size" json:"list_page_size"`
}

func (e Endpoint) Root() string { return path.Join(e.Mount, strings.TrimPrefix(e.Path, "/")) }

type DeletePolicy struct {
	Mode      string `yaml:"mode" json:"mode"`
	DelayDays int    `yaml:"delay_days" json:"delay_days"`
}
type Alist struct {
	URL            string   `yaml:"url" json:"url"`
	TokenEnv       string   `yaml:"token_env" json:"token_env"`
	UsernameEnv    string   `yaml:"username_env" json:"username_env"`
	PasswordEnv    string   `yaml:"password_env" json:"password_env"`
	ClientID       string   `yaml:"client_id" json:"client_id"`
	RequestTimeout Duration `yaml:"request_timeout" json:"request_timeout"`
	Concurrency    int      `yaml:"concurrency" json:"concurrency"`
}
type State struct {
	Database string `yaml:"database" json:"database"`
}
type Config struct {
	Version int   `yaml:"version" json:"version"`
	Alist   Alist `yaml:"alist" json:"alist"`
	State   State `yaml:"state" json:"state"`
	Jobs    []Job `yaml:"jobs" json:"jobs"`
}
type Job struct {
	ID           string       `yaml:"id" json:"id"`
	Name         string       `yaml:"name" json:"name"`
	Enabled      bool         `yaml:"enabled" json:"enabled"`
	Source       Endpoint     `yaml:"source" json:"source"`
	Destination  Endpoint     `yaml:"destination" json:"destination"`
	Compare      string       `yaml:"compare" json:"compare"`
	MinAge       Duration     `yaml:"min_age" json:"min_age"`
	Cron         string       `yaml:"cron" json:"cron"`
	DeletePolicy DeletePolicy `yaml:"delete_policy" json:"delete_policy"`
	Include      []string     `yaml:"include" json:"include"`
	Exclude      []string     `yaml:"exclude" json:"exclude"`
	PollInterval Duration     `yaml:"poll_interval" json:"poll_interval"`
	MaxAttempts  int          `yaml:"max_attempts" json:"max_attempts"`
}

func Overlap(a, b string) bool { return Within(a, b) || Within(b, a) }
func Within(root, p string) bool {
	root = path.Clean(root)
	p = path.Clean(p)
	return root == "/" || p == root || strings.HasPrefix(p, root+"/")
}
func Glob(pattern, rel string) bool {
	p, s := strings.Split(pattern, "/"), strings.Split(rel, "/")
	var match func(int, int) bool
	memo := map[[2]int]bool{}
	seen := map[[2]int]bool{}
	match = func(i, k int) bool {
		key := [2]int{i, k}
		if seen[key] {
			return memo[key]
		}
		seen[key] = true
		result := false
		if i == len(p) {
			result = k == len(s)
		} else if p[i] == "**" {
			result = match(i+1, k) || (k < len(s) && match(i, k+1))
		} else if k < len(s) {
			ok, _ := path.Match(p[i], s[k])
			result = ok && match(i+1, k+1)
		}
		memo[key] = result
		return result
	}
	return match(0, 0)
}
func (j Job) Excluded(rel string, isDir bool) bool {
	for p, dir := rel, isDir; p != "." && p != ""; p, dir = path.Dir(p), true {
		for _, g := range j.Exclude {
			if Glob(g, p) || (dir && Glob(g, p+"/")) {
				return true
			}
		}
	}
	return false
}
func (j Job) Selected(rel string) bool {
	if j.Excluded(rel, false) {
		return false
	}
	if len(j.Include) == 0 {
		return true
	}
	for _, g := range j.Include {
		if Glob(g, rel) {
			return true
		}
	}
	return false
}
