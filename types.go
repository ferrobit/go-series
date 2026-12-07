package series

import (
	"context"

	"github.com/ferrobit/go-series/latest"
	"github.com/ferrobit/go-series/types"
	"github.com/ferrobit/go-series/v5"
)

// Batch buffers many small writes; see [types.Batch].
type Batch = types.Batch

// BenchmarkOptions tells [Benchmark] what to measure.
type BenchmarkOptions = latest.BenchmarkOptions

// BenchmarkStep is one measurement of [Benchmark], passed to its [ProgressFunc].
type BenchmarkStep = latest.BenchmarkStep

// Config describes a database; see [types.Config] for every field.
type Config = types.Config

// Database is an open database; see [types.Database] for its methods.
type Database = types.Database

// FreeFunc closes what a constructor returned; it is never nil.
type FreeFunc = types.FreeFunc

// GenerateFunc fills the record number index for [Benchmark], key first.
type GenerateFunc = latest.GenerateFunc

// Logger receives warnings and background errors; see [types.Logger].
type Logger = types.Logger

// Mode tells [New] how to open a database.
type Mode = types.Mode

// NilLogger is a [Logger] that discards every message.
type NilLogger = types.NilLogger

// ProgressFunc receives every step of [Benchmark].
type ProgressFunc = latest.ProgressFunc

// Slice is a view of records as bytes; see [MakeSlice] and [MakeRawSlice].
type Slice = types.Slice

// Status describes the files of a database; see [types.Status].
type Status = types.Status

// UUID identifies a database.
type UUID = types.UUID

const (
	// BenchmarkPhaseFill is the phase of a step that fills a test database.
	BenchmarkPhaseFill = latest.BenchmarkPhaseFill
	// BenchmarkPhaseMeasure is the phase of a step that measures reads.
	BenchmarkPhaseMeasure = latest.BenchmarkPhaseMeasure
	// CompressionDefault is the default codec, the same as CompressionS2.
	CompressionDefault = latest.CompressionDefault
	// CompressionNone keeps data files unpacked.
	CompressionNone = latest.CompressionNone
	// CompressionS2 packs full data files with S2: fast packing, the fastest unpacking.
	CompressionS2 = latest.CompressionS2
	// CompressionZstd packs full data files with zstd: smaller files, slower unpacking.
	CompressionZstd = latest.CompressionZstd
	// ConfigName is the name of the configuration file in the folder of a database.
	ConfigName = types.ConfigName
	// CurrentVersion is the format of new databases.
	CurrentVersion = latest.CurrentVersion
	// DefaultCacheFiles is the default number of unpacked files kept in memory.
	DefaultCacheFiles = latest.DefaultCacheFiles
	// DefaultCompressionDelay is the default wait before a full file is packed.
	DefaultCompressionDelay = latest.DefaultCompressionDelay
	// DefaultFileSize is the default size of a data file, 2 MiB.
	DefaultFileSize = latest.DefaultFileSize
	// DefaultJournalSize is the default size at which the journal is checkpointed.
	DefaultJournalSize = latest.DefaultJournalSize
	// FilterColumns turns every 8-byte field into a column of differences before packing.
	FilterColumns = latest.FilterColumns
	// FilterKeyColumn makes a column of key differences, then the fields record by record.
	FilterKeyColumn = latest.FilterKeyColumn
	// FilterNone packs the records as they are.
	FilterNone = latest.FilterNone
	// JournalNone writes data files directly; a power loss may lose the latest changes.
	JournalNone = latest.JournalNone
	// JournalSync writes every change to a write-ahead journal first.
	JournalSync = latest.JournalSync
	// LevelBest packs smallest and slowest; unpacking stays as fast.
	LevelBest = latest.LevelBest
	// LevelBetter packs smaller than LevelFastest and a little slower.
	LevelBetter = latest.LevelBetter
	// LevelDefault is the middle level of zstd, about zstd level 3; S2 takes it as LevelFastest.
	LevelDefault = latest.LevelDefault
	// LevelFastest packs fastest; an empty Config.CompressionLevel means it.
	LevelFastest = latest.LevelFastest
	// ModeAccess masks the access part of a Mode.
	ModeAccess = types.ModeAccess
	// ModeCreate creates the database if the folder holds none.
	ModeCreate = types.ModeCreate
	// ModeExclusive, with ModeCreate, fails if the database exists.
	ModeExclusive = types.ModeExclusive
	// ModeReadOnly opens a database for reading; a write fails.
	ModeReadOnly = types.ModeReadOnly
	// ModeReadWrite opens a database for reading and writing.
	ModeReadWrite = types.ModeReadWrite
	// ModeTruncate removes all records on open.
	ModeTruncate = types.ModeTruncate
	// ModeWriteOnly opens a database for writing; a read fails.
	ModeWriteOnly = types.ModeWriteOnly
	// OldestVersion is the oldest format New still opens.
	OldestVersion = v5.CurrentVersion
	// PrefetchAuto picks the prefetch from the codec and the number of cores.
	PrefetchAuto = latest.PrefetchAuto
	// PrefetchNone is the prefetch of auto mode for unpacked files.
	PrefetchNone = latest.PrefetchNone
	// TypeSize is the longest data type name in bytes.
	TypeSize = latest.TypeSize
	// UUIDLength is the length of the text form of a UUID.
	UUIDLength = types.UUIDLength
	// UUIDSize is the size of a UUID in bytes.
	UUIDSize = types.UUIDSize
)

// Benchmark measures sequential reads in the folder path for every file size and prefetch
// of options and returns options.Config with the fastest FileSize, Prefetch and CacheFiles.
// It fills a test database for each file size and removes it afterwards. On Linux it drops
// the test files from the page cache before every pass; elsewhere it measures warm reads.
// progressFunc, if not nil, receives every step. Cancel ctx to stop it.
func Benchmark(ctx context.Context, path string, options BenchmarkOptions,
	progressFunc ProgressFunc) (Config, error) {
	return latest.Benchmark(ctx, path, options, progressFunc)
}

// BenchmarkFileSizes returns the file sizes [Benchmark] measures by default.
func BenchmarkFileSizes() []int {
	return latest.BenchmarkFileSizes()
}

// DefaultConfig returns the recommended configuration: 2 MiB files, S2 at its fastest
// level, no journal, automatic prefetch. Set RecordSize before creating a database.
func DefaultConfig() Config {
	return latest.DefaultConfig()
}

// Filters returns the filters this version knows: [FilterNone], [FilterColumns] and
// [FilterKeyColumn].
func Filters() []int {
	return latest.Filters()
}

// Levels returns the levels of a codec from the fastest to the smallest: fastest, better
// and best for S2 (Encode, EncodeBetter, EncodeBest of klauspost/compress); fastest,
// default, better and best for zstd (about zstd levels 1, 3, 7 and 11). No compression and
// an unknown codec have none. Unpacking speed hardly depends on the level, packing does.
func Levels(compression string) []string {
	return latest.Levels(compression)
}

// MakeRawSlice views data as records of size bytes.
func MakeRawSlice(data []byte, size int) Slice {
	return types.MakeRawSlice(data, size)
}

// MakeSlice views items as bytes without copying; T is the fixed-size record type.
func MakeSlice[T any](items []T) Slice {
	return types.MakeSlice(items)
}

// NewUUID returns a new random UUID.
func NewUUID() (UUID, error) {
	return types.NewUUID()
}

// NilFreeFunc is the empty [FreeFunc] returned with an error.
func NilFreeFunc() {
}

// ParseUUID parses the text form of a UUID; a zero UUID is refused.
func ParseUUID(text string) (UUID, error) {
	return types.ParseUUID(text)
}

// ValidateConfig checks a configuration without opening a database: no negative sizes, a
// valid prefetch, a known codec with one of its levels and a known journal mode.
func ValidateConfig(config Config) error {
	return latest.ValidateConfig(config)
}
