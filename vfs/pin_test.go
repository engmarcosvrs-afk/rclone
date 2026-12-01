package vfs

import (
	"context"
	"testing"
	"time"

	"github.com/rclone/rclone/fs/rc"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/lib/ranges"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// call the rc method with in
func pinTestCall(t *testing.T, method string, in rc.Params) (rc.Params, error) {
	call := rc.Calls.Get(method)
	require.NotNil(t, call)
	return call.Fn(context.Background(), in)
}

// wait for the fetch of the pinned files to finish and return vfs/pinned
func pinTestWait(t *testing.T, after time.Time) (out rc.Params) {
	require.Eventually(t, func() bool {
		var err error
		out, err = pinTestCall(t, "vfs/pinned", rc.Params{})
		require.NoError(t, err)
		finished, ok := out["finished"].(time.Time)
		return ok && !finished.Before(after) && !out["running"].(bool)
	}, 30*time.Second, 50*time.Millisecond)
	return out
}

func TestVFSPin(t *testing.T) {
	if *fstest.RemoteName != "" {
		t.Skip("Skipping test on non local remote")
	}
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeFull
	opt.HandleCaching = 0
	r, vfs := newTestVFSOpt(t, &opt)
	ctx := context.Background()
	r.WriteObject(ctx, "dir/a.txt", "hello", t1)
	r.WriteObject(ctx, "dir/b.txt", "pinned world", t1)
	r.WriteObject(ctx, "other.txt", "not pinned", t1)

	_, err := pinTestCall(t, "vfs/pin", rc.Params{"path": "missing"})
	assert.Error(t, err)

	start := time.Now()
	_, err = pinTestCall(t, "vfs/pin", rc.Params{"path": "/dir/"})
	require.NoError(t, err)
	out := pinTestWait(t, start)

	pins := out["pins"].([]rc.Params)
	require.Len(t, pins, 1)
	assert.Equal(t, "dir", pins[0]["path"])
	assert.Equal(t, int64(2), pins[0]["files"])
	assert.Equal(t, int64(17), pins[0]["bytes"])
	assert.Equal(t, int64(17), pins[0]["cached"])
	assert.Nil(t, pins[0]["error"])
	assert.Equal(t, int64(17), out["bytesPinned"])
	assert.True(t, vfs.cache.Item("dir/b.txt").HasRange(ranges.Range{Pos: 0, Size: 12}))

	// Things which aren't pinned are cleared
	got, err := vfs.ReadFile("other.txt")
	require.NoError(t, err)
	assert.Equal(t, "not pinned", string(got))
	assert.True(t, vfs.cache.Exists("other.txt"))
	out, err = pinTestCall(t, "vfs/clear-unpinned", rc.Params{})
	require.NoError(t, err)
	assert.Equal(t, 1, out["removed"])
	assert.Equal(t, int64(10), out["freed"])
	assert.False(t, vfs.cache.Exists("other.txt"))
	assert.True(t, vfs.cache.Exists("dir/a.txt"))

	// Unpinning frees the space
	out, err = pinTestCall(t, "vfs/unpin", rc.Params{"path": "dir"})
	require.NoError(t, err)
	assert.Equal(t, int64(17), out["freed"])
	assert.False(t, vfs.cache.Exists("dir/a.txt"))
	_, err = pinTestCall(t, "vfs/unpin", rc.Params{"path": "dir"})
	assert.Error(t, err)

	out, err = pinTestCall(t, "vfs/pinned", rc.Params{})
	require.NoError(t, err)
	assert.Len(t, out["pins"], 0)
}

func TestVFSPinNeedsFullCache(t *testing.T) {
	if *fstest.RemoteName != "" {
		t.Skip("Skipping test on non local remote")
	}
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeWrites
	_, _ = newTestVFSOpt(t, &opt)
	_, err := pinTestCall(t, "vfs/pin", rc.Params{"path": ""})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "--vfs-cache-mode full")
}
