package series

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"unsafe"

	"github.com/ferrobit/go-series/v5"
	"github.com/stretchr/testify/require"
)

type testTick struct {
	Time  uint64
	Price [2]float64
}

func TestCompressions_Codecs(t *testing.T) {
	t.Parallel()
	require.Equal(t, []string{CompressionNone, CompressionS2, CompressionZstd, CompressionMisa77,
		CompressionMisa77EC}, Compressions())
	require.Contains(t, []string{CompressionMisa77EC, CompressionS2}, DefaultCompression())
	require.Equal(t, DefaultLevel(DefaultCompression()), DefaultLevel(CompressionDefault))
	require.Equal(t, LevelBest, DefaultLevel(CompressionMisa77EC))
	require.Equal(t, LevelFastest, DefaultLevel(CompressionS2))
	require.Equal(t, Levels(DefaultCompression()), Levels(CompressionDefault))
	require.Equal(t, DefaultCompression(), DefaultConfig().Compression)
}

func TestMemory_Limit(t *testing.T) {
	defer SetMemoryLimit(DefaultMemoryLimit)
	require.Equal(t, MemoryStatus{Limit: DefaultMemoryLimit}, Memory())
	size := int(unsafe.Sizeof(testTick{}))
	database, freeFunc, err := New(filepath.Join(t.TempDir(), "db"), ModeReadWrite|ModeCreate,
		Config{RecordSize: size, FileSize: 64 * size, CacheFiles: 4})
	defer freeFunc()
	require.NoError(t, err)
	SetMemoryLimit(1 << 20)
	status := Memory()
	require.Equal(t, int64(1<<20), status.Limit)
	require.Equal(t, 1, status.Databases)
	require.Positive(t, status.Need)
	require.NoError(t, database.Sync())
	freeFunc()
	require.Equal(t, MemoryStatus{Limit: 1 << 20}, Memory())
}

func TestNew_Versions(t *testing.T) {
	t.Parallel()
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
		data := fmt.Sprintf("version = %v\nrecord_size = %v\n", OldestVersion-1, size)
		require.NoError(t, os.WriteFile(filepath.Join(path, ConfigName), []byte(data), 0o644))
		_, freeFunc, err := New(path, ModeReadOnly, Config{})
		defer freeFunc()
		require.ErrorContains(t, err, "unsupported version")
	}
	{
		path := filepath.Join(t.TempDir(), "db")
		ticks := []testTick{{Time: 1, Price: [2]float64{1.1, 1.2}}, {Time: 2,
			Price: [2]float64{1.3, 1.4}}}
		database, freeFunc, err := v5.New(path, ModeReadWrite|ModeCreate, Config{RecordSize: size,
			Compression: CompressionZstd})
		defer freeFunc()
		require.NoError(t, err)
		require.NoError(t, database.Write(MakeSlice(ticks)))
		freeFunc()
		database, freeFunc, err = New(path, ModeReadOnly, Config{})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, OldestVersion, database.Config().Version)
		result := make([]testTick, 3)
		count, err := database.Read(0, MakeSlice(result))
		require.NoError(t, err)
		require.Equal(t, ticks, result[:count])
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
