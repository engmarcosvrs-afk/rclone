package vfscache

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/operations"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// write contents to name in the cache and close it
func pinTestWrite(t *testing.T, c *Cache, name, contents string) *Item {
	item := c.Item(name)
	itemWrite(t, item, contents)
	require.NoError(t, item.Close(nil))
	return item
}

func TestCachePinPurge(t *testing.T) {
	_, c := newTestCache(t)

	pinTestWrite(t, c, "sub/dir/potato", "hello")
	pinTestWrite(t, c, "sub/dir2/potato2", "hello2")
	require.NoError(t, c.Pin("sub/dir"))
	c.updateUsed()
	assert.Equal(t, int64(11), c.used)
	assert.Equal(t, int64(5), c.pinnedUsed)

	// Too old - only the pinned file stays
	c.purgeOld(-10 * time.Second)
	assert.Equal(t, []string{
		`name="sub/dir/potato" opens=0 size=5`,
	}, itemAsString(c))

	// Over quota - pinned files don't count so the quota is met
	pinTestWrite(t, c, "sub/dir2/potato2", "hello2")
	c.opt.CacheMaxSize = 6
	c.purgeOverQuota()
	assert.Equal(t, []string{
		`name="sub/dir/potato" opens=0 size=5`,
		`name="sub/dir2/potato2" opens=0 size=6`,
	}, itemAsString(c))

	// Over quota without the pinned files
	c.opt.CacheMaxSize = 1
	c.purgeOverQuota()
	c.purgeClean()
	assert.Equal(t, []string{
		`name="sub/dir/potato" opens=0 size=5`,
	}, itemAsString(c))
}

func TestCachePinIsPinned(t *testing.T) {
	_, c := newTestCache(t)

	assert.False(t, c.IsPinned("a"))
	require.NoError(t, c.Pin("/a/b/"))
	require.NoError(t, c.Pin("a/b")) // already pinned
	assert.Equal(t, []string{"a/b"}, c.Pins())
	assert.False(t, c.IsPinned("a"))
	assert.True(t, c.IsPinned("a/b"))
	assert.True(t, c.IsPinned("a/b/c/d"))
	assert.False(t, c.IsPinned("a/bc"))

	require.NoError(t, c.Pin(""))
	assert.True(t, c.IsPinned("anything"))
	assert.Equal(t, []string{"", "a/b"}, c.Pins())
}

func TestCachePinPersist(t *testing.T) {
	r, c := newTestCache(t)
	require.NoError(t, c.Pin("a/b"))
	require.NoError(t, c.Pin("c"))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c2, err := New(ctx, r.Fremote, c.opt, nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"a/b", "c"}, c2.Pins())
}

func TestCacheUnpin(t *testing.T) {
	_, c := newTestCache(t)

	pinTestWrite(t, c, "dir/potato", "hello")
	pinTestWrite(t, c, "dir/sub/potato2", "hello2")
	pinTestWrite(t, c, "other", "hello3")
	require.NoError(t, c.Pin("dir"))
	require.NoError(t, c.Pin("dir/sub"))

	// dir/sub stays pinned so only dir/potato goes
	freed, err := c.Unpin("dir")
	require.NoError(t, err)
	assert.Equal(t, int64(5), freed)
	assert.Equal(t, []string{"dir/sub"}, c.Pins())
	assert.Equal(t, []string{
		`name="dir/sub/potato2" opens=0 size=6`,
		`name="other" opens=0 size=6`,
	}, itemAsString(c))

	_, err = c.Unpin("dir")
	assert.ErrorIs(t, err, ErrNotPinned)
}

func TestCacheClearUnpinned(t *testing.T) {
	_, c := newTestCache(t)

	pinTestWrite(t, c, "dir/potato", "hello")
	pinTestWrite(t, c, "other", "hello2")
	open := c.Item("open")
	itemWrite(t, open, "hello3")
	require.NoError(t, c.Pin("dir"))

	removed, freed := c.ClearUnpinned()
	assert.Equal(t, 1, removed)
	assert.Equal(t, int64(6), freed)
	assert.Equal(t, []string{
		`name="dir/potato" opens=0 size=5`,
		`name="open" opens=1 size=6`,
	}, itemAsString(c))
	require.NoError(t, open.Close(nil))
}

func TestCachePinRename(t *testing.T) {
	_, c := newTestCache(t)

	pinTestWrite(t, c, "dir/potato", "hello")
	pinTestWrite(t, c, "file", "hello2")
	require.NoError(t, c.Pin("dir"))
	require.NoError(t, c.Pin("file"))
	require.NoError(t, c.Pin("dirty"))

	require.NoError(t, c.DirRename("dir", "newdir"))
	require.NoError(t, c.Rename("file", "newfile", nil))
	assert.Equal(t, []string{"dirty", "newdir", "newfile"}, c.Pins())
	assert.True(t, c.IsPinned("newdir/potato"))
}

func TestSameFingerprint(t *testing.T) {
	assert.True(t, sameFingerprint("5,2026-12-01 00:00:00 +0000 UTC,abc", "5,2026-12-01 00:00:00 +0000 UTC,abc"))
	assert.True(t, sameFingerprint("5,2026-12-01 00:00:00 +0000 UTC,", "5,2026-12-01 00:00:00 +0000 UTC,abc"))
	assert.True(t, sameFingerprint("5,2026-12-01 00:00:00 +0000 UTC", "5,2026-12-01 00:00:00 +0000 UTC,abc"))
	assert.False(t, sameFingerprint("5,2026-12-01 00:00:00 +0000 UTC,abc", "5,2026-12-01 00:00:00 +0000 UTC,abd"))
	assert.False(t, sameFingerprint("5,2026-12-01 00:00:00 +0000 UTC", "6,2026-12-01 00:00:00 +0000 UTC"))
	assert.False(t, sameFingerprint("5,2026-12-01 00:00:00 +0000 UTC", "5,2026-12-02 00:00:00 +0000 UTC"))
}

func TestConflictName(t *testing.T) {
	when := time.Date(2026, 12, 1, 11, 46, 0, 0, time.UTC)
	for _, test := range []struct {
		in, prefix, suffix string
	}{
		{"dir/file.txt", "dir/file (conflito ", " 2026-12-01 11h46).txt"},
		{"file", "file (conflito ", " 2026-12-01 11h46)"},
		{".bashrc", ".bashrc (conflito ", " 2026-12-01 11h46)"},
		{"dir/.hidden", "dir/.hidden (conflito ", " 2026-12-01 11h46)"},
		{"dir.d/file", "dir.d/file (conflito ", " 2026-12-01 11h46)"},
	} {
		got := conflictName(test.in, when)
		assert.True(t, strings.HasPrefix(got, test.prefix), got)
		assert.True(t, strings.HasSuffix(got, test.suffix), got)
	}
}

// conflictFiles returns the conflicting copies of name on the remote
// with their contents
func conflictFiles(t *testing.T, f fs.Fs, dir, name string) map[string]string {
	ctx := context.Background()
	out := map[string]string{}
	entries, err := f.List(ctx, dir)
	require.NoError(t, err)
	for _, entry := range entries {
		o, ok := entry.(fs.Object)
		if !ok || !strings.HasPrefix(o.Remote(), name+" (conflito ") {
			continue
		}
		contents, err := operations.ReadFile(ctx, o)
		require.NoError(t, err)
		out[o.Remote()] = string(contents)
	}
	return out
}

func TestItemConflictCopy(t *testing.T) {
	r, c := newItemTestCache(t)
	c.opt.ConflictCopy = true
	ctx := context.Background()
	contents, obj, item := newFile(t, r, c, "existing")

	// Change the file here having read it all
	require.NoError(t, item.Open(obj))
	buf := make([]byte, len(contents))
	_, err := item.ReadAt(buf, 0)
	require.NoError(t, err)
	_, err = item.WriteAt([]byte("HELLO"), 0)
	require.NoError(t, err)

	// Change the file on the remote as well
	r.WriteObject(ctx, "existing", "changed elsewhere", time.Now().Add(time.Hour))

	var stored fs.Object
	avInfos = nil
	require.NoError(t, item.Close(func(o fs.Object) { stored = o }))

	// The remote change is kept and this one is alongside
	checkObject(t, r, "existing", "changed elsewhere")
	conflicts := conflictFiles(t, r.Fremote, "", "existing")
	require.Len(t, conflicts, 1)
	for name, got := range conflicts {
		assert.Equal(t, "HELLO"+contents[5:], got)
		require.Len(t, avInfos, 1)
		assert.Equal(t, name, avInfos[0].Remote)
	}
	require.NotNil(t, stored)
	assert.Equal(t, int64(len("changed elsewhere")), stored.Size())
	assert.False(t, item.IsDirty())
	assert.False(t, item.Exists())

	// Opening it again reads the remote file
	o2, err := r.Fremote.NewObject(ctx, "existing")
	require.NoError(t, err)
	require.NoError(t, item.Open(o2))
	buf = make([]byte, len("changed elsewhere"))
	_, err = item.ReadAt(buf, 0)
	require.NoError(t, err)
	assert.Equal(t, "changed elsewhere", string(buf))
	require.NoError(t, item.Close(nil))
}

func TestItemConflictCopyNoConflict(t *testing.T) {
	r, c := newItemTestCache(t)
	c.opt.ConflictCopy = true
	contents, obj, item := newFile(t, r, c, "existing")

	require.NoError(t, item.Open(obj))
	_, err := item.WriteAt([]byte("HELLO"), 0)
	require.NoError(t, err)
	require.NoError(t, item.Close(nil))
	checkObject(t, r, "existing", "HELLO"+contents[5:])

	// A second change based on the uploaded file isn't a conflict either
	obj, err = r.Fremote.NewObject(context.Background(), "existing")
	require.NoError(t, err)
	require.NoError(t, item.Open(obj))
	_, err = item.WriteAt([]byte("AGAIN"), 0)
	require.NoError(t, err)
	require.NoError(t, item.Close(nil))
	checkObject(t, r, "existing", "AGAIN"+contents[5:])

	assert.Len(t, conflictFiles(t, r.Fremote, "", "existing"), 0)
}

func TestItemConflictCopyNewFile(t *testing.T) {
	r, c := newItemTestCache(t)
	c.opt.ConflictCopy = true
	item, _ := c.get("new")

	require.NoError(t, item.Open(nil))
	_, err := item.WriteAt([]byte("made here"), 0)
	require.NoError(t, err)

	// Someone else makes a file with the same name first
	r.WriteObject(context.Background(), "new", "made elsewhere", time.Now())

	require.NoError(t, item.Close(nil))
	checkObject(t, r, "new", "made elsewhere")
	conflicts := conflictFiles(t, r.Fremote, "", "new")
	require.Len(t, conflicts, 1)
	for _, got := range conflicts {
		assert.Equal(t, "made here", got)
	}
}

func TestItemConflictCopyOwnUpload(t *testing.T) {
	r, c := newItemTestCache(t)
	c.opt.ConflictCopy = true

	// Upload a file from here
	item, _ := c.get("doc")
	require.NoError(t, item.Open(nil))
	_, err := item.WriteAt([]byte("first save"), 0)
	require.NoError(t, err)
	require.NoError(t, item.Close(nil))
	checkObject(t, r, "doc", "first save")

	// Save it again as a new file, as Word does by renaming a new file
	// over the old one, while the remote file is still the one from here
	c.Remove("doc")
	item, _ = c.get("doc")
	require.NoError(t, item.Open(nil))
	_, err = item.WriteAt([]byte("second save"), 0)
	require.NoError(t, err)
	require.NoError(t, item.Close(nil))

	checkObject(t, r, "doc", "second save")
	assert.Len(t, conflictFiles(t, r.Fremote, "", "doc"), 0)
}

func TestItemConflictCopyReplacedByRename(t *testing.T) {
	r, c := newItemTestCache(t)
	c.opt.ConflictCopy = true

	// Open the file here so the cache knows the remote version
	_, obj, item := newFile(t, r, c, "doc")
	require.NoError(t, item.Open(obj))
	require.NoError(t, item.Close(nil))

	// Save a new version as Word does, by renaming a new file over the
	// old one, while the remote file is still the version known here
	newItem, _ := c.get("doc.tmp")
	require.NoError(t, newItem.Open(nil))
	_, err := newItem.WriteAt([]byte("new version"), 0)
	require.NoError(t, err)
	require.NoError(t, c.Rename("doc.tmp", "doc", nil))
	require.NoError(t, newItem.Close(nil))

	checkObject(t, r, "doc", "new version")
	assert.Len(t, conflictFiles(t, r.Fremote, "", "doc"), 0)
}

func TestItemConflictCopyOff(t *testing.T) {
	r, c := newItemTestCache(t)
	contents, obj, item := newFile(t, r, c, "existing")

	require.NoError(t, item.Open(obj))
	buf := make([]byte, len(contents))
	_, err := item.ReadAt(buf, 0)
	require.NoError(t, err)
	_, err = item.WriteAt([]byte("HELLO"), 0)
	require.NoError(t, err)
	r.WriteObject(context.Background(), "existing", "changed elsewhere", time.Now().Add(time.Hour))
	require.NoError(t, item.Close(nil))

	// Without --vfs-conflict-copy the last upload wins
	checkObject(t, r, "existing", "HELLO"+contents[5:])
	assert.Len(t, conflictFiles(t, r.Fremote, "", "existing"), 0)
}
