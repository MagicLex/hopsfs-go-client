package hdfs

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// openTestDir makes a directory on the namenode NAMENODE_ADDRESS names, or on
// the ambient one, and removes it at the end.
func openTestDir(t *testing.T) (*Client, string) {
	base, client := "/_test", (*Client)(nil)
	if addr := os.Getenv("NAMENODE_ADDRESS"); addr != "" {
		var err error
		client, err = NewClient(ClientOptions{
			Addresses:         []string{addr},
			User:              os.Getenv("HADOOP_USER_NAME"),
			TLS:               os.Getenv("HOPSFS_TLS_CA") != "",
			RootCABundle:      os.Getenv("HOPSFS_TLS_CA"),
			ClientCertificate: os.Getenv("HOPSFS_TLS_CERT"),
			ClientKey:         os.Getenv("HOPSFS_TLS_KEY"),
		})
		require.NoError(t, err)
		t.Cleanup(func() { client.Close() })
		base = os.Getenv("HOPSFS_TEST_DIR")
	} else {
		client = getClient(t)
	}
	dir := path.Join(base, "open-with-size-"+strconv.FormatInt(time.Now().UnixNano(), 10))
	require.NoError(t, client.MkdirAll(dir, 0755))
	t.Cleanup(func() { assert.NoError(t, client.RemoveAll(dir)) })
	return client, dir
}

func put(t *testing.T, c *Client, name string, content []byte) {
	w, err := c.Create(name)
	require.NoError(t, err)
	_, err = w.Write(content)
	require.NoError(t, err)
	require.NoError(t, w.Close())
}

func TestOpenWithSizeReadsASmallFileInOneCall(t *testing.T) {
	c, dir := openTestDir(t)
	for _, size := range []int{1, 2000, maxDBFileSize} {
		name := path.Join(dir, strconv.Itoa(size))
		content := bytes.Repeat([]byte("x"), size)
		put(t, c, name, content)

		f, err := c.OpenWithSize(name, int64(size))
		require.NoError(t, err)
		assert.NoError(t, f.OneCallError())
		assert.Len(t, f.blocks, 1, "%d bytes: the open brought the data, so the read sends no call", size)

		got, err := io.ReadAll(f)
		require.NoError(t, err)
		assert.Equal(t, content, got)
		info, err := c.Stat(name)
		require.NoError(t, err)
		assert.Equal(t, info.Size(), f.Stat().Size())
		assert.Equal(t, info.ModTime(), f.Stat().ModTime())
		assert.Equal(t, info.(*FileInfo).FileId(), f.Stat().(*FileInfo).FileId())
	}
}

func TestOpenWithSizeSeeksInASmallFile(t *testing.T) {
	c, dir := openTestDir(t)
	name := path.Join(dir, "f")
	put(t, c, name, []byte("0123456789"))
	f, err := c.OpenWithSize(name, 10)
	require.NoError(t, err)
	b := make([]byte, 3)
	for _, off := range []int64{7, 0, 4} {
		_, err = f.ReadAt(b, off)
		require.NoError(t, err)
		assert.Equal(t, "0123456789"[off:off+3], string(b))
	}
}

func TestOpenWithSizeWithAWrongSize(t *testing.T) {
	c, dir := openTestDir(t)
	large := bytes.Repeat([]byte("0123456789abcdef"), 16*1024)
	put(t, c, path.Join(dir, "large"), large)
	put(t, c, path.Join(dir, "small"), []byte("small"))
	put(t, c, path.Join(dir, "empty"), nil)
	for _, tc := range []struct {
		name string
		size int64
		want []byte
	}{
		{"large", 5, large},
		{"large", int64(len(large)), large},
		{"small", 0, []byte("small")},
		{"small", 2, []byte("small")},
		{"small", 1 << 30, []byte("small")},
		{"empty", 5, []byte{}},
	} {
		f, err := c.OpenWithSize(path.Join(dir, tc.name), tc.size)
		require.NoError(t, err, "%s opened as %d bytes", tc.name, tc.size)
		got, err := io.ReadAll(f)
		require.NoError(t, err)
		assert.True(t, bytes.Equal(tc.want, got), "%s opened as %d bytes read %d", tc.name, tc.size, len(got))
	}
}

// The bytes and the status are of the version that was opened.
func TestOpenWithSizeKeepsTheVersionItOpened(t *testing.T) {
	c, dir := openTestDir(t)
	name := path.Join(dir, "f")
	put(t, c, name, []byte("first"))
	f, err := c.OpenWithSize(name, 5)
	require.NoError(t, err)
	require.NoError(t, c.Remove(name))
	put(t, c, name, []byte("the second version"))

	got, err := io.ReadAll(f)
	require.NoError(t, err)
	assert.Equal(t, "first", string(got))
	assert.EqualValues(t, 5, f.Stat().Size())
}

// The open passes as Open does, and the read is refused.
func TestOpenWithSizeWithoutReadAccess(t *testing.T) {
	c, dir := openTestDir(t)
	small, empty := path.Join(dir, "small"), path.Join(dir, "empty")
	put(t, c, small, []byte("small"))
	put(t, c, empty, nil)
	require.NoError(t, c.Chmod(small, 0200))
	require.NoError(t, c.Chmod(empty, 0200))

	f, err := c.OpenWithSize(small, 5)
	require.NoError(t, err)
	_, err = io.ReadAll(f)
	assert.True(t, errors.Is(err, os.ErrPermission), "%v", err)

	f, err = c.OpenWithSize(empty, 0)
	require.NoError(t, err)
	assert.NoError(t, f.OneCallError())
	got, err := io.ReadAll(f)
	require.NoError(t, err)
	assert.Empty(t, got)
}

func TestOpenWithSizeOfAMissingFileAndADirectory(t *testing.T) {
	c, dir := openTestDir(t)
	_, err := c.OpenWithSize(path.Join(dir, "absent"), 5)
	assert.True(t, os.IsNotExist(err), "%v", err)

	f, err := c.OpenWithSize(dir, 5)
	require.NoError(t, err)
	assert.True(t, f.Stat().IsDir())
}
