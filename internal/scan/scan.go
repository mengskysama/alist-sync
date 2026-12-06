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
)

type Inventory struct {
	Source map[string]model.ScanEntry
	Target map[string]model.ScanEntry
}

func SourcePath(j config.Job, js model.JobState, rel string) string {
	if js.SourceIsFile {
		return j.Source.Root()
	}
	return path.Join(j.Source.Root(), rel)
}

func Source(ctx context.Context, c *alist.Client, j config.Job, js *model.JobState, r *model.Run) (map[string]model.ScanEntry, error) {
	reader := c.Reader(j.Source)
	find := reader.Find
	if js.SourceIsFile {
		find = reader.FindInParent
	}
	root, err := find(ctx, j.Source.Root())
	if err != nil {
		return nil, err
	}
	result := map[string]model.ScanEntry{}
	if root == nil {
		if js.SourceIsFile {
			return result, nil
		}
		return nil, fmt.Errorf("source root %s is absent; refusing an incomplete scan", j.Source.Root())
	}
	js.SourceIsFile = !root.IsDir

	var walk func(string, model.Object) error
	walk = func(rel string, o model.Object) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		excluded := j.Excluded(rel, o.IsDir)
		item := model.ScanEntry{Rel: rel, Object: o, Selected: rel != "" && !excluded && j.Selected(rel)}
		if excluded {
			r.Stats.Excluded++
			result[rel] = item
			return nil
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
			result[rel] = item
			return nil
		}
		if item.Selected {
			r.Stats.Directories++
		}
		objects, err := reader.List(ctx, path.Join(j.Source.Root(), rel))
		if err != nil {
			return err
		}
		item.EmptyDir = len(objects) == 0
		result[rel] = item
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
		return nil, err
	}
	return result, nil
}

// Target lists every parent needed for the full plan, but never descends into unrelated target trees.
func Target(ctx context.Context, c *alist.Client, j config.Job, source map[string]model.ScanEntry, entries map[string]model.Entry) (map[string]model.ScanEntry, error) {
	reader := c.Reader(j.Destination)
	root, err := reader.Find(ctx, j.Destination.Root())
	if err != nil {
		return nil, err
	}
	result := map[string]model.ScanEntry{}
	if root == nil {
		return result, nil
	}
	if !root.IsDir {
		return nil, fmt.Errorf("destination root is not a directory")
	}
	result[""] = model.ScanEntry{Rel: "", Object: *root}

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
			o, ok := result[rel]
			if !ok || !o.Object.IsDir {
				listed[rel] = true
				return nil
			}
		}
		objects, err := reader.List(ctx, path.Join(j.Destination.Root(), rel))
		if err != nil {
			return err
		}
		for _, o := range objects {
			child := path.Join(rel, o.Name)
			result[child] = model.ScanEntry{Rel: child, Object: o}
		}
		listed[rel] = true
		return nil
	}

	if err = load(""); err != nil {
		return nil, err
	}
	for _, item := range source {
		if item.Selected {
			if err = load(path.Dir(item.Rel)); err != nil {
				return nil, err
			}
		}
	}
	for _, e := range entries {
		if j.Selected(e.Rel) {
			if err = load(path.Dir(e.Rel)); err != nil {
				return nil, err
			}
		}
	}
	return result, nil
}

// Refresh starts at the closest scanned parent and uses fresh listings to confirm presence or absence.
func Refresh(ctx context.Context, c *alist.Client, endpoint config.Endpoint, scanned map[string]model.ScanEntry, rel string) (*model.Object, error) {
	parent := path.Dir(rel)
	for {
		if parent == "." {
			parent = ""
		}
		if item, ok := scanned[parent]; ok && item.Object.IsDir {
			break
		}
		if parent == "" {
			return nil, fmt.Errorf("directory %s was unavailable during the scan", endpoint.Root())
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
			return nil, fmt.Errorf("path %s is not a directory", dir)
		}
		remainder = rest
	}
}
