package hdfs

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path"
	"strconv"
	"sync"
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
	dir := path.Join(base, "open-located-"+strconv.FormatInt(time.Now().UnixNano(), 10))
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

const inBlocks = 100 * 1024 // more than HopsFS stores in its database

func TestOpenLocatedReadsASmallFileInOneCall(t *testing.T) {
	c, dir := openTestDir(t)
	for _, size := range []int{1, 2000, 64 * 1024} {
		name := path.Join(dir, strconv.Itoa(size))
		content := bytes.Repeat([]byte("x"), size)
		put(t, c, name, content)

		info, blocks, err := c.getLocatedFileInfo(name)
		require.NoError(t, err)
		if !hasData(info, blocks) {
			t.Skip("a namenode without HABLE-463")
		}
		f, err := c.OpenLocated(name)
		require.NoError(t, err)
		assert.NoError(t, f.OneCallError())
		assert.True(t, hasData(f.info.(*FileInfo), f.blocks), "%d bytes: the open brought the data", size)
		got, err := io.ReadAll(f)
		require.NoError(t, err)
		assert.Equal(t, content, got)
		assert.Equal(t, info.ModTime(), f.Stat().ModTime())
	}
}

func TestOpenLocatedReadsEverySize(t *testing.T) {
	c, dir := openTestDir(t)
	for _, size := range []int{0, 1, 64 * 1024, 64*1024 + 1, inBlocks} {
		name := path.Join(dir, strconv.Itoa(size))
		content := bytes.Repeat([]byte("0123456789abcdef"), size/16+1)[:size]
		put(t, c, name, content)
		f, err := c.OpenLocated(name)
		require.NoError(t, err)
		assert.Equal(t, size > 0, len(f.blocks) > 0)
		if f.OneCallError() != nil { // a namenode without HABLE-463 is asked once
			assert.True(t, c.noLocatedInfo.Load())
			again, err := c.OpenLocated(name)
			require.NoError(t, err)
			assert.NoError(t, again.OneCallError())
		}
		if size > 7 {
			b := make([]byte, 3)
			_, err = f.ReadAt(b, 7)
			require.NoError(t, err)
			assert.Equal(t, content[7:10], b)
			_, err = f.Seek(0, io.SeekStart)
			require.NoError(t, err)
		}
		got, err := io.ReadAll(f)
		require.NoError(t, err)
		assert.True(t, bytes.Equal(content, got), "%d bytes: read %d", size, len(got))
	}
}

// The name goes to another file after the open and before the first read.
func TestAnOpenReaderKeepsItsFile(t *testing.T) {
	c, dir := openTestDir(t)
	name, other := path.Join(dir, "f"), path.Join(dir, "other")
	for _, size := range []int{10, inBlocks} {
		for change, do := range map[string]func() error{
			"deleted":      func() error { return c.Remove(name) },
			"replaced":     func() error { return c.Rename(other, name) },
			"renamed away": func() error { require.NoError(t, c.Rename(name, name+".bak")); return c.Rename(other, name) },
		} {
			old := bytes.Repeat([]byte("o"), size)
			put(t, c, name, old)
			put(t, c, other, bytes.Repeat([]byte("n"), size+1))
			f, err := c.OpenLocated(name)
			require.NoError(t, err)
			require.NoError(t, do())
			got, err := io.ReadAll(f)
			require.NoError(t, err, "%s, %d bytes", change, size)
			assert.True(t, bytes.Equal(old, got), "%s, %d bytes: reads %d, first %.4q", change, size, len(got), got)

			err = f.Relocate(name)
			assert.True(t, os.IsNotExist(err), "%s: that name is no longer this file: %v", change, err)
			if change == "renamed away" {
				require.NoError(t, f.Relocate(name+".bak"))
				b := make([]byte, 4)
				_, err = f.ReadAt(b, 0)
				require.NoError(t, err)
				assert.Equal(t, "oooo", string(b))
			}
			for _, n := range []string{name, name + ".bak", other} {
				if err := c.Remove(n); err != nil {
					require.True(t, os.IsNotExist(err), "%v", err)
				}
			}
		}
	}
}

// Each version is one letter and has its own length. An open during a save gives one whole version.
func TestOpenLocatedDuringSaves(t *testing.T) {
	c, dir := openTestDir(t)
	name := path.Join(dir, "f")
	size := func(v int) int { return inBlocks + v%7*10 }
	save := func(v int) {
		put(t, c, name+".tmp", bytes.Repeat([]byte{byte('a' + v%7)}, size(v)))
		require.NoError(t, c.Rename(name+".tmp", name))
	}
	save(0)
	done := make(chan struct{})
	var readers sync.WaitGroup
	for r := 0; r < 4; r++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for opens := 0; ; opens++ {
				select {
				case <-done:
					assert.Greater(t, opens, 10)
					return
				default:
				}
				f, err := c.OpenLocated(name)
				if !assert.NoError(t, err) {
					return
				}
				got, err := io.ReadAll(f)
				f.Close()
				if errors.Is(err, os.ErrNotExist) || !assert.NotEmpty(t, got, "%v", err) {
					return
				}
				v := int(got[0] - 'a')
				if !assert.Equal(t, size(v), len(got)) || !assert.Equal(t, len(got), bytes.Count(got, got[:1])) {
					return
				}
			}
		}()
	}
	for v := 1; v <= 25; v++ {
		save(v)
	}
	close(done)
	readers.Wait()
}

// A file that grows all the time still opens. While an append is open, HopsFS lists its last block
// apart and the read may fail, with Open too. A read that passes has what the status says, or more.
func TestOpenLocatedOfAGrowingFile(t *testing.T) {
	c, dir := openTestDir(t)
	name := path.Join(dir, "f")
	put(t, c, name, bytes.Repeat([]byte("x"), inBlocks))
	done := make(chan struct{})
	defer func() { <-done }()
	go func() {
		defer close(done)
		for i := 0; i < 15; i++ {
			w, err := c.Append(name)
			if !assert.NoError(t, err) {
				return
			}
			_, err = w.Write([]byte("xxxx"))
			assert.NoError(t, err)
			assert.NoError(t, w.Close())
		}
	}()
	for grows := true; grows; {
		select {
		case <-done:
			grows = false
		default:
		}
		f, err := c.OpenLocated(name)
		require.NoError(t, err)
		got, err := io.ReadAll(f)
		if !grows {
			require.NoError(t, err)
			assert.Len(t, got, inBlocks+15*4)
		}
		if err == nil {
			assert.GreaterOrEqual(t, int64(len(got)), f.Stat().Size())
		}
	}
}

// The open passes as Open does, and the read is refused.
func TestOpenLocatedWithoutReadAccess(t *testing.T) {
	c, dir := openTestDir(t)
	for _, size := range []int{0, 5, inBlocks} {
		name := path.Join(dir, strconv.Itoa(size))
		put(t, c, name, make([]byte, size))
		require.NoError(t, c.Chmod(name, 0200))
		f, err := c.OpenLocated(name)
		require.NoError(t, err)
		got, err := io.ReadAll(f)
		assert.Empty(t, got)
		assert.Equal(t, size > 0, errors.Is(err, os.ErrPermission), "%d bytes: %v", size, err)
	}
}

func TestOpenLocatedOfAMissingFileAndADirectory(t *testing.T) {
	c, dir := openTestDir(t)
	_, err := c.OpenLocated(path.Join(dir, "absent"))
	assert.True(t, os.IsNotExist(err), "%v", err)

	f, err := c.OpenLocated(dir)
	require.NoError(t, err)
	assert.True(t, f.Stat().IsDir())
}
