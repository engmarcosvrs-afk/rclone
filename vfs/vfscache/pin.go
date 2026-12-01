package vfscache

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/rclone/rclone/fs"
)

// ErrNotPinned is returned by Unpin if the path isn't pinned
var ErrNotPinned = errors.New("not pinned")

// pinFileName returns the file the pins of the cache rooted at
// relativeDirOSPath are kept in.
//
// This is outside the vfs and vfsMeta trees so it can't clash with a
// cached file.
func pinFileName(parentOSPath, relativeDirOSPath string) string {
	return filepath.Join(parentOSPath, "vfsPin", relativeDirOSPath+".json")
}

// loadPins reads the pins from disk, if any
func (c *Cache) loadPins() error {
	data, err := os.ReadFile(c.pinFile)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to read pins: %w", err)
	}
	var pins []string
	if err := json.Unmarshal(data, &pins); err != nil {
		return fmt.Errorf("failed to decode pins %q: %w", c.pinFile, err)
	}
	for i := range pins {
		pins[i] = clean(pins[i])
	}
	slices.Sort(pins)
	c.pins = slices.Compact(pins)
	return nil
}

// _savePins writes the pins to disk
//
// call with pinMu held
func (c *Cache) _savePins() error {
	if err := os.MkdirAll(filepath.Dir(c.pinFile), 0700); err != nil {
		return fmt.Errorf("failed to make pin directory: %w", err)
	}
	pins := c.pins
	if pins == nil {
		pins = []string{}
	}
	data, err := json.Marshal(pins)
	if err != nil {
		return err
	}
	// Write then rename so a crash can't leave the pins half written
	tmp := c.pinFile + ".tmp"
	if err := os.WriteFile(tmp, data, 0600); err != nil {
		return fmt.Errorf("failed to write pins: %w", err)
	}
	if err := os.Rename(tmp, c.pinFile); err != nil {
		return fmt.Errorf("failed to write pins: %w", err)
	}
	return nil
}

// isUnder returns true if name is dir or inside it. "" is the root.
func isUnder(name, dir string) bool {
	return dir == "" || name == dir || strings.HasPrefix(name, dir+"/")
}

// IsPinned returns true if name is pinned or is inside a pinned
// directory.
func (c *Cache) IsPinned(name string) bool {
	name = clean(name)
	c.pinMu.Lock()
	defer c.pinMu.Unlock()
	for _, p := range c.pins {
		if isUnder(name, p) {
			return true
		}
	}
	return false
}

// Pins returns the pinned paths, sorted
func (c *Cache) Pins() []string {
	c.pinMu.Lock()
	defer c.pinMu.Unlock()
	return slices.Clone(c.pins)
}

// Pin keeps name, a file or a directory, in the cache.
//
// Pinned files are never removed by the cache age or size limits and
// don't count towards --vfs-cache-max-size. It doesn't fetch the data.
func (c *Cache) Pin(name string) error {
	name = clean(name)
	c.pinMu.Lock()
	defer c.pinMu.Unlock()
	if slices.Contains(c.pins, name) {
		return nil
	}
	c.pins = append(c.pins, name)
	slices.Sort(c.pins)
	return c._savePins()
}

// Unpin removes the pin on name and removes the files it no longer
// keeps from the cache if they aren't in use or waiting to upload.
//
// It returns ErrNotPinned if name wasn't pinned and the number of
// bytes freed.
func (c *Cache) Unpin(name string) (freed int64, err error) {
	name = clean(name)
	c.pinMu.Lock()
	i := slices.Index(c.pins, name)
	if i < 0 {
		c.pinMu.Unlock()
		return 0, ErrNotPinned
	}
	c.pins = slices.Delete(c.pins, i, i+1)
	err = c._savePins()
	c.pinMu.Unlock()
	if err != nil {
		return 0, err
	}
	_, freed = c.removeUnpinned(name)
	return freed, nil
}

// ClearUnpinned removes every file which isn't pinned from the cache
// if it isn't in use or waiting to upload.
//
// It returns the number of files removed and the bytes freed.
func (c *Cache) ClearUnpinned() (removed int, freed int64) {
	return c.removeUnpinned("")
}

// removeUnpinned removes the files under dir which aren't pinned from
// the cache if they aren't in use or waiting to upload.
func (c *Cache) removeUnpinned(dir string) (removed int, freed int64) {
	c.updateUsed()
	c.mu.Lock()
	defer c.mu.Unlock()
	for name, item := range c.item {
		if !isUnder(name, dir) || c.IsPinned(name) {
			continue
		}
		before := c.used
		c.removeNotInUse(item, 0, false)
		if _, ok := c.item[name]; !ok {
			removed++
			freed += before - c.used
		}
	}
	c.purgeEmptyDirs("", true)
	fs.Infof(c.fremote, "vfs cache: removed %d unpinned files under %q freeing %v", removed, dir, fs.SizeSuffix(freed))
	return removed, freed
}

// renamePins moves the pins on oldName and inside it to newName
func (c *Cache) renamePins(oldName, newName string) {
	oldName, newName = clean(oldName), clean(newName)
	c.pinMu.Lock()
	defer c.pinMu.Unlock()
	changed := false
	for i, p := range c.pins {
		if oldName != "" && isUnder(p, oldName) {
			c.pins[i] = clean(newName + p[len(oldName):])
			changed = true
		}
	}
	if !changed {
		return
	}
	slices.Sort(c.pins)
	c.pins = slices.Compact(c.pins)
	if err := c._savePins(); err != nil {
		fs.Errorf(c.fremote, "vfs cache: %v", err)
	}
}

// PinnedSize returns the number of bytes of pinned files in the cache
func (c *Cache) PinnedSize() int64 {
	c.updateUsed()
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.pinnedUsed
}
