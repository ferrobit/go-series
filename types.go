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

// MemoryStatus tells the memory that the open databases of the process share; see [Memory].
type MemoryStatus = latest.MemoryStatus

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
	// CompressionDefault is the default codec: CompressionMisa77EC at LevelBest when misa77 is
	// built in (cgo), CompressionS2 at LevelFastest without cgo.
	CompressionDefault = latest.CompressionDefault
	// CompressionMisa77 packs full data files with misa77 levels 1 to 6 (pure LZ): slow packing,
	// the fastest unpacking, about twice the speed of S2. Needs cgo.
	CompressionMisa77 = latest.CompressionMisa77
	// CompressionMisa77EC packs full data files with misa77 levels 11 to 13 (LZ and Huffman
	// codes): slow packing, files smaller than zstd's best level gives, unpacking about three
	// times faster than zstd. Needs cgo.
	CompressionMisa77EC = latest.CompressionMisa77EC
	// CompressionNone keeps data files unpacked.
	CompressionNone = latest.CompressionNone
	// CompressionS2 packs full data files with S2: fast packing and fast unpacking, pure Go.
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
	// DefaultMemoryLimit is the default limit of the memory of the unpacked files of all open
	// databases, 1 GiB; see [SetMemoryLimit].
	DefaultMemoryLimit = latest.DefaultMemoryLimit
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
	// LevelBest packs smallest and slowest; unpacking stays as fast. An empty
	// Config.CompressionLevel means it for misa77 and misa77ec.
	LevelBest = latest.LevelBest
	// LevelBetter packs smaller than LevelFastest and a little slower.
	LevelBetter = latest.LevelBetter
	// LevelDefault is the middle level of zstd (about zstd level 3) and of misa77 (level 3); S2
	// takes it as LevelFastest.
	LevelDefault = latest.LevelDefault
	// LevelFastest packs fastest; an empty Config.CompressionLevel means it for S2 and zstd.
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

// Compressions returns the codecs this version knows: [CompressionNone], [CompressionS2],
// [CompressionZstd], [CompressionMisa77] and [CompressionMisa77EC]. The last two need cgo.
func Compressions() []string {
	return latest.Compressions()
}

// DefaultCompression returns the codec [CompressionDefault] stands for: [CompressionMisa77EC]
// when misa77 is built in (cgo), [CompressionS2] otherwise.
func DefaultCompression() string {
	return latest.DefaultCompression()
}

// DefaultConfig returns the recommended configuration: 2 MiB files, the default codec at its
// default level (misa77ec at its best level, S2 at its fastest without cgo), no journal,
// automatic prefetch. Set RecordSize before creating a database.
func DefaultConfig() Config {
	return latest.DefaultConfig()
}

// DefaultLevel returns the level an empty Config.CompressionLevel means for a codec:
// [LevelBest] for misa77 and misa77ec, [LevelFastest] for the others.
func DefaultLevel(compression string) string {
	return latest.DefaultLevel(compression)
}

// Filters returns the filters this version knows: [FilterNone], [FilterColumns] and
// [FilterKeyColumn].
func Filters() []int {
	return latest.Filters()
}

// Levels returns the levels of a codec from the fastest to the smallest: fastest, better
// and best for S2 (Encode, EncodeBetter, EncodeBest of klauspost/compress); fastest,
// default, better and best for zstd (about zstd levels 1, 3, 7 and 11) and misa77 (levels 1,
// 3, 5 and 6); fastest, better and best for misa77ec (levels 11, 12 and 13).
// [CompressionDefault] has the levels of [DefaultCompression]. No compression and an unknown
// codec have none. Unpacking speed hardly depends on the level, packing does.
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

// Memory returns the memory that the open databases of the process share: the limit, what the
// open databases would take with full caches, the unpacked files they hold now and the buffers
// kept for reuse. Databases of format 5 keep their own memory and are not counted.
func Memory() MemoryStatus {
	return latest.Memory()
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

// SetMemoryLimit sets the most memory the unpacked files of all open databases of the process may
// take, in bytes; zero or less means no limit. The databases share one pool: while they need less
// than the limit (CacheFiles files each), every one keeps its whole cache. Over the limit every
// database keeps its part of the limit, in proportion to its need, but at least two files, and
// reads ahead less. The limit is soft: a read never waits for memory; the database that reads
// gives back its oldest files at once, the others in the background. The free buffers kept for
// reuse stay within a sixteenth of the limit and go when the last database closes. All databases
// also share the packing slots, one per core.
func SetMemoryLimit(limit int64) {
	latest.SetMemoryLimit(limit)
}

// ValidateConfig checks a configuration without opening a database: no negative sizes, a
// valid prefetch, a known codec with one of its levels and a known journal mode.
func ValidateConfig(config Config) error {
	return latest.ValidateConfig(config)
}
