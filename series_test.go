package series

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"
)

type testTick struct {
	Time  uint64
	Price [2]float64
}

func TestNew_Versions(t *testing.T) {
	size := int(unsafe.Sizeof(testTick{}))
	{
		path := filepath.Join(t.TempDir(), "db")
		database, freeFunc, err := New(path, ModeReadWrite|ModeCreate, Config{RecordSize: size})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, CurrentVersion, database.Config().Version)
		freeFunc()
		database, freeFunc, err = New(path, ModeReadOnly, Config{})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, size, database.Config().RecordSize)
	}
	{
		path := t.TempDir()
		data := fmt.Sprintf("version = %v\nrecord_size = %v\n", CurrentVersion-1, size)
		require.NoError(t, os.WriteFile(filepath.Join(path, ConfigName), []byte(data), 0o644))
		_, freeFunc, err := New(path, ModeReadOnly, Config{})
		defer freeFunc()
		require.ErrorContains(t, err, "unsupported version")
	}
	{
		path := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(path, ConfigName), []byte("version = "),
			0o644))
		_, freeFunc, err := New(path, ModeReadOnly, Config{})
		defer freeFunc()
		require.ErrorContains(t, err, "series.New failed")
		require.ErrorContains(t, err, "failed to read config")
	}
}
