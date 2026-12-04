package config

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"gopkg.in/yaml.v3"
)

type rawConfig struct {
	Version int   `yaml:"version"`
	Alist   Alist `yaml:"alist"`
	State   struct {
		Database string `yaml:"database"`
	} `yaml:"state"`
	Jobs []rawJob `yaml:"jobs"`
}

type rawEndpoint struct {
	Mount        string    `yaml:"mount"`
	Path         string    `yaml:"path"`
	ListInterval *Duration `yaml:"list_interval"`
	ListPageSize *int      `yaml:"list_page_size"`
}

type rawDeletePolicy struct {
	Mode      string `yaml:"mode"`
	DelayDays *int   `yaml:"delay_days"`
}

type rawJob struct {
	ID           string          `yaml:"id"`
	Name         string          `yaml:"name"`
	Enabled      *bool           `yaml:"enabled"`
	Source       rawEndpoint     `yaml:"source"`
	Destination  rawEndpoint     `yaml:"destination"`
	Compare      string          `yaml:"compare"`
	MinAge       *Duration       `yaml:"min_age"`
	Interval     *Duration       `yaml:"interval"`
	DeletePolicy rawDeletePolicy `yaml:"delete_policy"`
	Include      []string        `yaml:"include"`
	Exclude      []string        `yaml:"exclude"`
	PollInterval *Duration       `yaml:"poll_interval"`
	MaxAttempts  *int            `yaml:"max_attempts"`
}

func (r rawEndpoint) withDefaults(defaultInterval time.Duration) Endpoint {
	e := Endpoint{
		Mount:        r.Mount,
		Path:         r.Path,
		ListInterval: Duration(defaultInterval),
		ListPageSize: DefaultListPageSize,
	}
	if r.ListInterval != nil {
		e.ListInterval = *r.ListInterval
	}
	if r.ListPageSize != nil {
		e.ListPageSize = *r.ListPageSize
	}
	return e
}

func (r rawJob) toJob() (Job, error) {
	mode := r.DeletePolicy.Mode
	if mode == "" {
		mode = DeleteKeep
	}
	if r.DeletePolicy.DelayDays != nil && mode != DeleteDelayed {
		return Job{}, fmt.Errorf("delay_days is only accepted in delayed mode")
	}
	j := Job{
		ID:           r.ID,
		Name:         r.Name,
		Enabled:      true,
		Source:       r.Source.withDefaults(10 * time.Second),
		Destination:  r.Destination.withDefaults(5 * time.Second),
		Compare:      CompareSizeMtime,
		Interval:     Duration(6 * time.Hour),
		DeletePolicy: DeletePolicy{Mode: mode},
		Include:      r.Include,
		Exclude:      r.Exclude,
		PollInterval: Duration(time.Second),
		MaxAttempts:  3,
	}
	if r.Enabled != nil {
		j.Enabled = *r.Enabled
	}
	if r.Compare != "" {
		j.Compare = r.Compare
	}
	if r.MinAge != nil {
		j.MinAge = *r.MinAge
	}
	if r.Interval != nil {
		j.Interval = *r.Interval
	}
	if r.DeletePolicy.DelayDays != nil {
		j.DeletePolicy.DelayDays = *r.DeletePolicy.DelayDays
	}
	if r.PollInterval != nil {
		j.PollInterval = *r.PollInterval
	}
	if r.MaxAttempts != nil {
		j.MaxAttempts = *r.MaxAttempts
	}
	return j, nil
}

func Load(filename string) (*Config, error) {
	f, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	raw := rawConfig{
		Version: 1,
		Alist: Alist{
			TokenEnv:       "ALIST_TOKEN",
			UsernameEnv:    "ALIST_USERNAME",
			PasswordEnv:    "ALIST_PASSWORD",
			ClientID:       "alist-sync",
			RequestTimeout: Duration(30 * time.Second),
			Concurrency:    1,
		},
	}
	raw.State.Database = "./data/alist-sync.db"

	d := yaml.NewDecoder(f)
	d.KnownFields(true)
	if err = d.Decode(&raw); err != nil {
		return nil, err
	}
	var extra any
	if err = d.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("configuration must contain one YAML document")
	}

	c := &Config{
		Version: raw.Version,
		Alist:   raw.Alist,
		State:   raw.State,
		Jobs:    make([]Job, len(raw.Jobs)),
	}
	for i, rj := range raw.Jobs {
		j, err := rj.toJob()
		if err != nil {
			return nil, err
		}
		c.Jobs[i] = j
	}
	if err = c.Validate(); err != nil {
		return nil, err
	}
	if !filepath.IsAbs(c.State.Database) {
		absolute, err := filepath.Abs(filepath.Join(filepath.Dir(filename), c.State.Database))
		if err != nil {
			return nil, err
		}
		c.State.Database = absolute
	}
	return c, nil
}
