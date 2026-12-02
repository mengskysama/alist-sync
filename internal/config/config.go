package config

import (
	"fmt"
	"path"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type Duration time.Duration

func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	if n.Tag != "!!str" {
		return fmt.Errorf("duration must be a string such as 1s or 6h")
	}
	v, err := time.ParseDuration(n.Value)
	*d = Duration(v)
	return err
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
	Mount        string   `yaml:"mount"`
	Path         string   `yaml:"path"`
	ListInterval Duration `yaml:"list_interval"`
	ListPageSize int      `yaml:"list_page_size"`
}

func (e Endpoint) Root() string { return path.Join(e.Mount, strings.TrimPrefix(e.Path, "/")) }

type DeletePolicy struct {
	Mode      string `yaml:"mode"`
	DelayDays int    `yaml:"delay_days"`
}
type Alist struct {
	URL            string   `yaml:"url"`
	TokenEnv       string   `yaml:"token_env"`
	UsernameEnv    string   `yaml:"username_env"`
	PasswordEnv    string   `yaml:"password_env"`
	ClientID       string   `yaml:"client_id"`
	RequestTimeout Duration `yaml:"request_timeout"`
	Concurrency    int      `yaml:"concurrency"`
}
type Config struct {
	Version int   `yaml:"version"`
	Alist   Alist `yaml:"alist"`
	State   struct {
		Database string `yaml:"database"`
	} `yaml:"state"`
	Jobs []Job `yaml:"jobs"`
}
type Job struct {
	ID           string       `yaml:"id"`
	Name         string       `yaml:"name"`
	Enabled      bool         `yaml:"enabled"`
	Source       Endpoint     `yaml:"source"`
	Destination  Endpoint     `yaml:"destination"`
	Compare      string       `yaml:"compare"`
	Interval     Duration     `yaml:"interval"`
	DeletePolicy DeletePolicy `yaml:"delete_policy"`
	Include      []string     `yaml:"include"`
	Exclude      []string     `yaml:"exclude"`
	PollInterval Duration     `yaml:"poll_interval"`
	MaxAttempts  int          `yaml:"max_attempts"`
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
func (j Job) Excluded(rel string) bool {
	for p := rel; p != "." && p != ""; p = path.Dir(p) {
		for _, g := range j.Exclude {
			if Glob(g, p) || Glob(g, p+"/") {
				return true
			}
		}
	}
	return false
}
func (j Job) Selected(rel string) bool {
	if j.Excluded(rel) {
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
