package series

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"

	"github.com/BurntSushi/toml"
	"github.com/ferrobit/go-series/latest"
	"github.com/ferrobit/go-series/v5"
)

type versionHeader struct {
	Version int `toml:"version"`
}

// New creates or opens the database in the folder path. It reads the format from
// series.toml and opens the database with the engine of that format; a new database gets the
// current format. mode is [ModeReadOnly], [ModeWriteOnly] or [ModeReadWrite], optionally with
// [ModeCreate], [ModeExclusive] and [ModeTruncate]; on create config needs RecordSize. New
// takes an exclusive lock on the folder. Call the returned [FreeFunc] to close the database; it
// is never nil, so it may be deferred before the error check.
func New(path string, mode Mode, config Config) (Database, FreeFunc, error) {
	version, err := readVersion(path)
	if err != nil {
		return nil, NilFreeFunc, fmt.Errorf("series.New failed: %w", err)
	}
	// NOTE: A frozen format gets its own case, for example "case 5: return v5.New(...)".
	// Any other version goes to latest, which creates a new database or refuses the old one.
	switch version {
	case v5.CurrentVersion:
		return v5.New(path, mode, config)
	default:
		return latest.New(path, mode, config)
	}
}

func readVersion(path string) (int, error) {
	var header versionHeader
	configPath := filepath.Join(path, ConfigName)
	if _, err := toml.DecodeFile(configPath, &header); errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	} else if err != nil {
		return 0, fmt.Errorf("failed to read config '%v': %w", configPath, err)
	}
	return header.Version, nil
}
