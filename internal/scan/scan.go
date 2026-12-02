package scan

import (
	"context"
	"fmt"
	"log/slog"
	"path"
	"strings"

	"alist-sync/internal/alist"
	"alist-sync/internal/config"
	"alist-sync/internal/model"
	"alist-sync/internal/state"
)

func SourcePath(j config.Job, js model.JobState, rel string) string {
	if js.SourceIsFile {
		return j.Source.Root()
	}
	return path.Join(j.Source.Root(), rel)
}

func Source(ctx context.Context, c *alist.Client, s *state.Store, j config.Job, js *model.JobState, r *model.Run) error {
	reader := c.Reader(j.Source)
	find := reader.Find
	if js.SourceIsFile {
		find = reader.FindInParent
	}
	root, err := find(ctx, j.Source.Root())
	if err != nil {
		return err
	}
	if root == nil {
		if js.SourceIsFile {
			return nil
		}
		return fmt.Errorf("source root %s is absent; refusing an incomplete scan", j.Source.Root())
	}
	js.SourceIsFile = !root.IsDir
	items := make([]model.ScanEntry, 0, 256)
	add := func(item model.ScanEntry) error {
		items = append(items, item)
		if len(items) < cap(items) {
			return nil
		}
		err := s.AddScans(r.ID, model.SideSource, items)
		items = items[:0]
		return err
	}
	var walk func(string, model.Object) error
	walk = func(rel string, o model.Object) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		excluded := j.Excluded(rel)
		item := model.ScanEntry{Rel: rel, Object: o, Selected: rel != "" && !excluded && j.Selected(rel)}
		if excluded {
			r.Stats.Excluded++
			return add(item)
		}
		if !o.IsDir {
			if item.Selected {
				if o.Modified.IsZero() {
					return fmt.Errorf("source file %s has no modification time", rel)
				}
				r.Stats.Files++
				r.Stats.Bytes += o.Size
			} else {
				r.Stats.Excluded++
			}
			return add(item)
		}
		if item.Selected {
			r.Stats.Directories++
		}
		objects, err := reader.List(ctx, path.Join(j.Source.Root(), rel))
		if err != nil {
			return err
		}
		item.EmptyDir = len(objects) == 0
		if err = add(item); err != nil {
			return err
		}
		slog.Info("scanning source", "job", j.ID, "directory", rel, "entries", len(objects))
		for _, child := range objects {
			if err = walk(path.Join(rel, child.Name), child); err != nil {
				return err
			}
		}
		return nil
	}
	var rel string
	if !root.IsDir {
		rel = path.Base(j.Source.Root())
	}
	if err = walk(rel, *root); err != nil {
		return err
	}
	return s.AddScans(r.ID, model.SideSource, items)
}

// Target lists every parent needed for the full plan, but never descends into unrelated target trees.
func Target(ctx context.Context, c *alist.Client, s *state.Store, j config.Job, js model.JobState, r *model.Run) error {
	reader := c.Reader(j.Destination)
	root, err := reader.Find(ctx, j.Destination.Root())
	if err != nil {
		return err
	}
	if root == nil {
		return nil
	}
	if !root.IsDir {
		return fmt.Errorf("destination root is not a directory")
	}
	if err = s.AddScan(r.ID, model.SideTarget, model.ScanEntry{Rel: "", Object: *root}); err != nil {
		return err
	}
	listed := map[string]bool{}
	var load func(string) error
	load = func(rel string) error {
		if rel == "." {
			rel = ""
		}
		if listed[rel] {
			return nil
		}
		if rel != "" {
			if err := load(path.Dir(rel)); err != nil {
				return err
			}
			o, err := s.Scan(r.ID, model.SideTarget, rel)
			if err != nil {
				return err
			}
			if o == nil || !o.Object.IsDir {
				listed[rel] = true
				return nil
			}
		}
		objects, err := reader.List(ctx, path.Join(j.Destination.Root(), rel))
		if err != nil {
			return err
		}
		items := make([]model.ScanEntry, 0, len(objects))
		for _, o := range objects {
			child := path.Join(rel, o.Name)
			items = append(items, model.ScanEntry{Rel: child, Object: o})
		}
		if err = s.AddScans(r.ID, model.SideTarget, items); err != nil {
			return err
		}
		listed[rel] = true
		return nil
	}
	if err = load(""); err != nil {
		return err
	}
	if err = s.ForEachScan(r.ID, model.SideSource, func(item model.ScanEntry) error {
		if !item.Selected {
			return nil
		}
		return load(path.Dir(item.Rel))
	}); err != nil {
		return err
	}
	return s.ForEachEntry(j.ID, js.Mapping, func(e model.Entry) error {
		if j.Selected(e.Rel) {
			return load(path.Dir(e.Rel))
		}
		return nil
	})
}

// Refresh starts at the closest scanned parent and uses fresh listings to confirm presence or absence.
func Refresh(ctx context.Context, c *alist.Client, s *state.Store, endpoint config.Endpoint, run string, side model.ScanSide, rel string) (*model.Object, error) {
	parent := path.Dir(rel)
	for {
		if parent == "." {
			parent = ""
		}
		item, err := s.Scan(run, side, parent)
		if err != nil {
			return nil, err
		}
		if item != nil && item.Object.IsDir {
			break
		}
		if parent == "" {
			return nil, fmt.Errorf("%s directory %s was unavailable during the scan", side, endpoint.Root())
		}
		parent = path.Dir(parent)
	}

	reader := c.Reader(endpoint)
	dir := path.Join(endpoint.Root(), parent)
	remainder := rel
	if parent != "" {
		remainder = strings.TrimPrefix(rel, parent+"/")
	}
	for {
		name, rest, nested := strings.Cut(remainder, "/")
		item, err := reader.InDirectory(ctx, dir, name)
		if err != nil || item == nil || !nested {
			return item, err
		}
		dir = path.Join(dir, name)
		if !item.IsDir {
			return nil, fmt.Errorf("%s path %s is not a directory", side, dir)
		}
		remainder = rest
	}
}
