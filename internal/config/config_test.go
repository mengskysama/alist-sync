package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestConfigDefaultsAndValidation(t *testing.T) {
	base := `alist:
  url: http://localhost:5244/subpath
jobs:
  - id: photos
    source: {mount: /source, path: /Photos/Family album}
    destination: {mount: /backup, path: /photos}
`
	for _, tc := range []struct {
		name, config string
		wantErr      bool
		interval     time.Duration
	}{
		{"defaults", base, false, 10 * time.Second},
		{"zero source interval", strings.Replace(base, "path: /Photos/Family album}", "path: /Photos/Family album, list_interval: 0s}", 1), false, 0},
		{"negative source interval", strings.Replace(base, "path: /Photos/Family album}", "path: /Photos/Family album, list_interval: -1s}", 1), true, 0},
		{"negative destination interval", strings.Replace(base, "path: /photos}", "path: /photos, list_interval: -1s}", 1), true, 0},
		{"invalid global concurrency", strings.Replace(base, "  url:", "  concurrency: 0\n  url:", 1), true, 0},
		{"zero source page size", strings.Replace(base, "path: /Photos/Family album}", "path: /Photos/Family album, list_page_size: 0}", 1), true, 0},
		{"negative destination page size", strings.Replace(base, "path: /photos}", "path: /photos, list_page_size: -1}", 1), true, 0},
		{"unknown top-level alist field", strings.Replace(base, "  url:", "  unknown_field: 10s\n  url:", 1), true, 0},
		{"unknown job field", base + "    unknown_field: 8\n", true, 0},
		{"unknown nested policy field", base + "    delete_policy: {mode: delayed, dayz: 7}\n", true, 0},
		{"job sequence instead of mapping", "alist: {url: http://localhost}\njobs: [[id]]\n", true, 0},
		{"delay requires days", base + "    delete_policy: {mode: delayed}\n", true, 0},
		{"delay_days rejected in keep mode", base + "    delete_policy: {mode: keep, delay_days: 7}\n", true, 0},
		{"negative min_age", base + "    min_age: -1h\n", true, 0},
		{"negative day min_age", base + "    min_age: -1d\n", true, 0},
		{"invalid day duration", base + "    min_age: 1d2d\n", true, 0},
		{"invalid cron fields", base + "    cron: \"0 10 * *\"\n", true, 0},
		{"invalid cron impossible date", base + "    cron: \"0 0 31 2 *\"\n", true, 0},
		{"old interval rejected", base + "    interval: 6h\n", true, 0},
		{"source destination overlap", strings.Replace(base, "mount: /backup, path: /photos", "mount: /source, path: /Photos", 1), true, 0},
		{"cross-job destination overlap", base + "  - id: videos\n    source: {mount: /source, path: /Videos}\n    destination: {mount: /backup, path: /photos/sub}\n", true, 0},
		{"duplicate job id", base + "  - id: photos\n    source: {mount: /source, path: /Other}\n    destination: {mount: /backup, path: /other}\n", true, 0},
		{"invalid job id", strings.Replace(base, "id: photos", "id: bad/id", 1), true, 0},
		{"path traversal", strings.Replace(base, "/Photos/Family album", "/../Photos", 1), true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			filename := filepath.Join(dir, "config.yaml")
			if err := os.WriteFile(filename, []byte(tc.config), 0600); err != nil {
				t.Fatal(err)
			}
			c, err := Load(filename)
			if tc.wantErr {
				if err == nil {
					t.Fatal("expected configuration error")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if c.Jobs[0].Source.ListInterval.Value() != tc.interval {
				t.Fatalf("interval=%s", c.Jobs[0].Source.ListInterval.Value())
			}
			if c.Jobs[0].Destination.ListInterval.Value() != 5*time.Second {
				t.Fatal("destination default must be 5s")
			}
			if c.Jobs[0].Source.ListPageSize != 1000 || c.Jobs[0].Destination.ListPageSize != 1000 {
				t.Fatal("both endpoints must default to 1000 entries per page")
			}
			if c.Jobs[0].Source.Root() != "/source/Photos/Family album" {
				t.Fatal("absolute storage path discarded mount")
			}
			if !c.Jobs[0].Enabled || c.Alist.Concurrency != 1 {
				t.Fatal("job defaults not applied")
			}
			if c.Jobs[0].PollInterval.Value() != time.Second {
				t.Fatal("poll_interval default must be 1s")
			}
			if c.Jobs[0].MinAge.Value() != 0 {
				t.Fatalf("min_age default must be 0, got %s", c.Jobs[0].MinAge.Value())
			}
			if c.Jobs[0].Cron != DefaultCron {
				t.Fatalf("cron default=%q, want %q", c.Jobs[0].Cron, DefaultCron)
			}
			wantDB := filepath.Join(dir, "data", "alist-sync.db")
			if c.State.Database != wantDB {
				t.Fatalf("database=%q, want %q", c.State.Database, wantDB)
			}
		})
	}
}

func TestSelectionRules(t *testing.T) {
	j := Job{Include: []string{"**/*.jpg"}, Exclude: []string{"**/private", "**/._*"}}
	for name, want := range map[string]bool{"a.jpg": true, "2022/a.jpg": true, "a.txt": false, "private/a.jpg": false, "2022/private/a.jpg": false, "2022/._a.jpg": false} {
		if got := j.Selected(name); got != want {
			t.Errorf("%s: got %t, want %t", name, got, want)
		}
	}
}

func TestHiddenFilesAndDirectoriesExcluded(t *testing.T) {
	j := Job{Exclude: []string{"**/.*"}}
	for name, want := range map[string]bool{".DS_Store": false, "._photo.jpg": false, ".cache": false, ".cache/a.txt": false, "photos/.git/config": false, "photos/nested/.secret": false, "photos/a.jpg": true, "photos/v1.2/video.mp4": true, "regular.txt": true} {
		if got := j.Selected(name); got != want {
			t.Errorf("%s selected=%t, want %t", name, got, want)
		}
	}
}

func TestTrailingSlashExcludeMatchesOnlyDirectories(t *testing.T) {
	j := Job{Exclude: []string{"cache/", "**/tmp/"}}
	if j.Excluded("cache", false) {
		t.Fatal("trailing-slash exclude matched regular file cache")
	}
	if !j.Excluded("cache", true) {
		t.Fatal("trailing-slash exclude did not match directory cache")
	}
	if !j.Excluded("cache/file.txt", false) {
		t.Fatal("trailing-slash exclude did not match file inside directory cache")
	}
	if j.Excluded("a/tmp", false) {
		t.Fatal("trailing-slash exclude matched nested regular file a/tmp")
	}
	if !j.Excluded("a/tmp", true) || !j.Excluded("a/tmp/x.bin", false) {
		t.Fatal("trailing-slash exclude did not match nested tmp directory or its child")
	}
}

func TestParseDurationWithDays(t *testing.T) {
	for input, want := range map[string]time.Duration{
		"0s":    0,
		"0h":    0,
		"0d":    0,
		"30m":   30 * time.Minute,
		"1h":    time.Hour,
		"1d":    24 * time.Hour,
		"2d12h": 60 * time.Hour,
		"-1d":   -24 * time.Hour,
	} {
		got, err := parseDuration(input)
		if err != nil || got != want {
			t.Errorf("parseDuration(%q) = %v, %v; want %v", input, got, err, want)
		}
	}
	for _, bad := range []string{"d", "1.5d", "1d-2h", "1d2d", "abc"} {
		if _, err := parseDuration(bad); err == nil {
			t.Errorf("parseDuration(%q) succeeded, want error", bad)
		}
	}
}
