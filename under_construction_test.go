package hdfs

import (
	"os"
	"path"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUnderConstructionUntilTheWriterCloses(t *testing.T) {
	c, dir := openTestDir(t)
	for name, size := range map[string]int{"empty": 0, "small": 2000, "blocks": inBlocks} {
		file := path.Join(dir, name)
		w, err := c.Create(file)
		require.NoError(t, err)
		_, err = w.Write(make([]byte, size))
		require.NoError(t, err)
		open, err := c.UnderConstruction(file)
		require.NoError(t, err)
		assert.True(t, open, "%s, before the close", name)
		require.NoError(t, w.Close())
		open, err = c.UnderConstruction(file)
		require.NoError(t, err)
		assert.False(t, open, "%s, after the close", name)
	}
	_, err := c.UnderConstruction(path.Join(dir, "missing"))
	assert.ErrorIs(t, err, os.ErrNotExist)
}
