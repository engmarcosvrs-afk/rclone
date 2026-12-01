package vfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/rc"
	"github.com/rclone/rclone/lib/ranges"
	"github.com/rclone/rclone/vfs/vfscache"
	"github.com/rclone/rclone/vfs/vfscommon"
)

// Pinned files are checked for changes and fetched this long after
// the VFS starts and then every pinRefreshInterval.
var (
	pinStartDelay      = 20 * time.Second
	pinRefreshInterval = 15 * time.Minute
)

// pinChunk is how much of a pinned file is fetched at once
const pinChunk = 4 * 1024 * 1024

// pinInfo is the state of one pinned path after the last fetch
type pinInfo struct {
	Files  int64  // files under the path
	Bytes  int64  // size of those files
	Cached int64  // bytes of them which are in the cache
	Error  string // last error, if any
}

// pinState is the progress of fetching the pinned files
type pinState struct {
	mu       sync.Mutex
	running  bool
	current  string // file being fetched
	started  time.Time
	finished time.Time
	info     map[string]pinInfo
}

// startPinner starts the background fetching of pinned files for
// cache, stopping when ctx is cancelled.
func (vfs *VFS) startPinner(ctx context.Context, cache *vfscache.Cache) {
	go func() {
		defer vfscommon.RecoverPanic(vfs.f, nil)
		timer := time.NewTimer(pinStartDelay)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
			case <-vfs.pinKick:
			}
			vfs.fetchPinned(ctx, cache)
			timer.Reset(pinRefreshInterval)
		}
	}()
}

// kickPinner starts fetching the pinned files now if it isn't already
func (vfs *VFS) kickPinner() {
	select {
	case vfs.pinKick <- struct{}{}:
	default:
	}
}

// fetchPinned brings every pinned file into the cache, replacing the
// ones which have changed on the remote.
func (vfs *VFS) fetchPinned(ctx context.Context, cache *vfscache.Cache) {
	pins := cache.Pins()
	st := &vfs.pinState
	st.mu.Lock()
	st.running = true
	st.started = time.Now()
	st.mu.Unlock()
	infos := make(map[string]pinInfo, len(pins))
	for _, p := range pins {
		if ctx.Err() != nil {
			break
		}
		var info pinInfo
		node, err := vfs.Stat(p)
		if err == nil {
			err = vfs.fetchNode(ctx, cache, node, &info)
		}
		if err != nil {
			info.Error = err.Error()
			fs.Errorf(p, "vfs pin: %v", err)
		}
		infos[p] = info
	}
	st.mu.Lock()
	st.running = false
	st.current = ""
	st.finished = time.Now()
	st.info = infos
	st.mu.Unlock()
}

// fetchNode fetches the file node or every file under the directory
// node adding them to info. It carries on after errors returning the
// first.
func (vfs *VFS) fetchNode(ctx context.Context, cache *vfscache.Cache, node Node, info *pinInfo) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	switch x := node.(type) {
	case *Dir:
		nodes, err := x.ReadDirAll()
		if err != nil {
			return err
		}
		var firstErr error
		for _, child := range nodes {
			if err := vfs.fetchNode(ctx, cache, child, info); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		return firstErr
	case *File:
		size := x.Size()
		info.Files++
		info.Bytes += size
		cached, err := vfs.fetchFile(ctx, x)
		info.Cached += cached
		if err != nil {
			return fmt.Errorf("%s: %w", x.Path(), err)
		}
	}
	return nil
}

// fetchFile brings the parts of f which are missing from the cache in,
// returning how many bytes of it are in the cache.
//
// Opening the file swaps a cached copy which is out of date for the
// remote one.
func (vfs *VFS) fetchFile(ctx context.Context, f *File) (cached int64, err error) {
	h, err := f.Open(os.O_RDONLY)
	if err != nil {
		return 0, err
	}
	defer fs.CheckClose(h, &err)
	fh, ok := h.(*RWFileHandle)
	if !ok {
		return 0, errors.New("not using the cache")
	}
	fh.mu.Lock()
	err = fh.openPending()
	size := fh._size()
	fh.mu.Unlock()
	if err != nil {
		return 0, err
	}
	vfs.pinState.mu.Lock()
	vfs.pinState.current = f.Path()
	vfs.pinState.mu.Unlock()
	buf := make([]byte, pinChunk)
	for off := int64(0); off < size; off += pinChunk {
		if err := ctx.Err(); err != nil {
			return cached, err
		}
		n := min(int64(pinChunk), size-off)
		if !fh.item.HasRange(ranges.Range{Pos: off, Size: n}) {
			_, err = fh.ReadAt(buf[:n], off)
			if err != nil && err != io.EOF {
				return cached, err
			}
		}
		cached += n
	}
	return cached, nil
}

func init() {
	rc.Add(rc.Call{
		Path:  "vfs/pin",
		Fn:    rcPin,
		Title: "Keep a file or directory in the VFS cache.",
		Help: `
This keeps the file or every file in the directory given as path=
in the cache, fetching them in the background. Pinned files are not
removed by --vfs-cache-max-age or --vfs-cache-max-size, are kept
up to date with the remote and survive a restart if the same
--cache-dir is used. It needs --vfs-cache-mode full.

    rclone rc vfs/pin path=dir/file.txt
` + getVFSHelp,
	})
	rc.Add(rc.Call{
		Path:  "vfs/unpin",
		Fn:    rcUnpin,
		Title: "Stop keeping a file or directory in the VFS cache.",
		Help: `
This removes a pin made with vfs/pin and removes the files it kept
from the cache unless they are open or waiting to upload. It returns
the bytes freed.

    rclone rc vfs/unpin path=dir/file.txt
` + getVFSHelp,
	})
	rc.Add(rc.Call{
		Path:  "vfs/pinned",
		Fn:    rcPinned,
		Title: "List the pinned files and directories.",
		Help: `
This returns

- pins - the pinned paths, each with the files and bytes under it and
  the bytes in the cache as of the last fetch, and any error
- running - true while the pinned files are being fetched
- current - the file being fetched
- bytesPinned - bytes of pinned files in the cache
- started, finished - times of the last fetch

    rclone rc vfs/pinned
` + getVFSHelp,
	})
	rc.Add(rc.Call{
		Path:  "vfs/clear-unpinned",
		Fn:    rcClearUnpinned,
		Title: "Remove everything which isn't pinned from the VFS cache.",
		Help: `
This removes the files which aren't pinned from the cache unless they
are open or waiting to upload. It returns the files removed and the
bytes freed.

    rclone rc vfs/clear-unpinned
` + getVFSHelp,
	})
}

// pinCache returns the cache of the VFS named in "fs" if it can pin
func pinCache(in rc.Params) (*VFS, *vfscache.Cache, error) {
	vfs, err := getVFS(in)
	if err != nil {
		return nil, nil, err
	}
	if vfs.cache == nil || vfs.Opt.CacheMode < vfscommon.CacheModeFull {
		return nil, nil, errors.New("pinning needs --vfs-cache-mode full")
	}
	return vfs, vfs.cache, nil
}

func rcPin(ctx context.Context, in rc.Params) (out rc.Params, err error) {
	vfs, cache, err := pinCache(in)
	if err != nil {
		return nil, err
	}
	p, err := in.GetString("path")
	if err != nil {
		return nil, err
	}
	p = strings.Trim(p, "/")
	if _, err = vfs.Stat(p); err != nil {
		return nil, fmt.Errorf("can't pin %q: %w", p, err)
	}
	if err = cache.Pin(p); err != nil {
		return nil, err
	}
	vfs.kickPinner()
	return rc.Params{}, nil
}

func rcUnpin(ctx context.Context, in rc.Params) (out rc.Params, err error) {
	_, cache, err := pinCache(in)
	if err != nil {
		return nil, err
	}
	p, err := in.GetString("path")
	if err != nil {
		return nil, err
	}
	freed, err := cache.Unpin(strings.Trim(p, "/"))
	if err != nil {
		return nil, fmt.Errorf("can't unpin %q: %w", p, err)
	}
	return rc.Params{"freed": freed}, nil
}

func rcPinned(ctx context.Context, in rc.Params) (out rc.Params, err error) {
	vfs, cache, err := pinCache(in)
	if err != nil {
		return nil, err
	}
	st := &vfs.pinState
	st.mu.Lock()
	defer st.mu.Unlock()
	pins := []rc.Params{}
	for _, p := range cache.Pins() {
		pin := rc.Params{"path": p}
		if info, ok := st.info[p]; ok {
			pin["files"] = info.Files
			pin["bytes"] = info.Bytes
			pin["cached"] = info.Cached
			if info.Error != "" {
				pin["error"] = info.Error
			}
		}
		pins = append(pins, pin)
	}
	out = rc.Params{
		"pins":        pins,
		"running":     st.running,
		"current":     st.current,
		"bytesPinned": cache.PinnedSize(),
	}
	if !st.started.IsZero() {
		out["started"] = st.started
	}
	if !st.finished.IsZero() {
		out["finished"] = st.finished
	}
	return out, nil
}

func rcClearUnpinned(ctx context.Context, in rc.Params) (out rc.Params, err error) {
	_, cache, err := pinCache(in)
	if err != nil {
		return nil, err
	}
	removed, freed := cache.ClearUnpinned()
	return rc.Params{"removed": removed, "freed": freed}, nil
}
