package hdfs

import (
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestContentSummaryDir(t *testing.T) {
	client := getClient(t)

	baleet(t, "/_test/dirforcs")
	mkdirp(t, "/_test/dirforcs/1")
	mkdirp(t, "/_test/dirforcs/2")
	touch(t, "/_test/dirforcs/foo")
	touch(t, "/_test/dirforcs/1/bar")

	resp, err := client.GetContentSummary("/_test/dirforcs")
	require.NoError(t, err)

	assert.EqualValues(t, 2, resp.FileCount())
	assert.EqualValues(t, 3, resp.DirectoryCount())
}

func TestContentSummaryFile(t *testing.T) {
	client := getClient(t)

	resp, err := client.GetContentSummary("/_test/foo.txt")
	require.NoError(t, err)

	assert.EqualValues(t, 4, resp.Size())
	assert.True(t, resp.SizeAfterReplication() >= 4)
	assert.EqualValues(t, 1, resp.FileCount())
	assert.EqualValues(t, 0, resp.DirectoryCount())
}

func TestContentSummaryNonExistent(t *testing.T) {
	client := getClient(t)

	resp, err := client.GetContentSummary("/_test/nonexistent")
	assertPathError(t, err, "content summary", "/_test/nonexistent", os.ErrNotExist)
	assert.Nil(t, resp)
}

func TestContentSummaryDirWithoutPermission(t *testing.T) {
	client2 := getClientForUser(t, "gohdfs2")

	mkdirpMask(t, "/_test/accessdenied", 0700)
	touchMask(t, "/_test/accessdenied/foo", 0600)

	_, err := client2.GetContentSummary("/_test/accessdenied/foo")
	assertPathError(t, err, "content summary", "/_test/accessdenied/foo", os.ErrPermission)
}

func TestLastUpdatedContentSummary(t *testing.T) {
	client := getClient(t)

	baleet(t, "/_test/dirforlucs")
	mkdirp(t, "/_test/dirforlucs/1")
	touch(t, "/_test/dirforlucs/1/bar")

	// Without a quota the namenode walks the tree, and both quotas read as none.
	resp, err := client.GetLastUpdatedContentSummary("/_test/dirforlucs")
	require.NoError(t, err)

	assert.EqualValues(t, 3, resp.FileAndDirectoryCount())
	assert.Negative(t, resp.SpaceQuota())
	assert.Negative(t, resp.NameQuota())
}

func TestLastUpdatedContentSummaryNonExistent(t *testing.T) {
	client := getClient(t)

	resp, err := client.GetLastUpdatedContentSummary("/_test/nonexistent")
	assertPathError(t, err, "last updated content summary", "/_test/nonexistent", os.ErrNotExist)
	assert.Nil(t, resp)
}
