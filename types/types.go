package types

import (
	"syscall"
	"time"
)

// FreeFunc releases what a constructor returned, such as a database or a batch. A returned
// FreeFunc is never nil: on an error it is an empty function, so it may be deferred before the
// error check.
type FreeFunc func() // NOTE: Always call returned FreeFunc with defer.
// Mode tells New how to open a database, like the flags of os.OpenFile: one of [ModeReadOnly],
// [ModeWriteOnly] and [ModeReadWrite], optionally combined with [ModeCreate], [ModeExclusive]
// and [ModeTruncate].
type Mode int

// Logger receives the messages of a database: what it did on its own and what went wrong in
// the background. Every method takes a format and arguments, as fmt.Printf does. Set it in
// [Config.Log]; a nil logger discards the messages.
type Logger interface {
	// Debug tells about routine work: a database is opened, data files are merged.
	Debug(format string, arguments ...any)
	// Error tells about a failure of background work, such as storing a packed file.
	Error(format string, arguments ...any)
	// Info tells about a notable event; the current formats do not use it.
	Info(format string, arguments ...any)
	// Warn tells about a problem the database worked around: a file of another database is
	// skipped or removed, a journal is replayed after a crash.
	Warn(format string, arguments ...any)
}

// NilLogger is a [Logger] that discards every message.
type NilLogger struct {
}

// Config describes a database. New writes it to series.toml when it creates a database and
// reads it back on open. On open a non-zero stored field of the caller's Config (UUID, Type,
// FileSize, RecordSize, Filter) must match the stored value, and a non-zero runtime field
// (batches, compression, cache, journal, prefetch, log) replaces the stored value while the
// database is open. Start from DefaultConfig of package series and set at least RecordSize.
type Config struct {
	// Version is the format of the database. A new database always gets the current format;
	// on open it is read from series.toml.
	Version int `toml:"version"`
	// UUID identifies the database; every data file and the journal carry it. Empty on create
	// makes a new random one; on open a non-empty UUID must match the stored one.
	UUID string `toml:"uuid"`
	// Provider is a free-form label stored in series.toml, for example the source of the data.
	Provider string `toml:"provider"`
	// Symbol is a free-form label stored in series.toml, for example "EURUSD".
	Symbol string `toml:"symbol"`
	// Type names the data type of the records, up to 16 bytes, for example "ticks". It is
	// stored and written into the header of every data file; empty on open takes the stored
	// one, otherwise it must match.
	Type string `toml:"type"`
	// FileSize is the size of one data file in bytes, 2 MiB by default. Stored; bigger files
	// mean fewer files and longer reads of one file.
	FileSize int `toml:"file_size"`
	// RecordSize is the size of one record in bytes; it is required on create and stored.
	// Zero on open takes the stored one. The first 8 bytes of a record are its key.
	RecordSize int `toml:"record_size"`
	// Filter rearranges the records of a file before it is packed: 0 none, 1 columns of
	// differences, 2 a key column, then the fields record by record. Filters 1 and 2 need a
	// record size that is a multiple of 8. Stored; see Filters of package series.
	Filter int `toml:"filter"`
	// BatchSize is the number of bytes a [Batch] buffers before it writes them in the
	// background; zero means FileSize.
	BatchSize int `toml:"batch_size"`
	// BatchCount is the number of records a [Batch] buffers before it writes them; zero means
	// no limit by count.
	BatchCount int `toml:"batch_count"`
	// BatchTimeout is the longest time records stay in a [Batch] before they are written,
	// one second by default.
	BatchTimeout time.Duration `toml:"batch_timeout"`
	// Compression is the codec of full data files: "none", "s2" or "zstd"; "default" and an
	// empty value on create mean "s2". Files are packed after CompressionDelay; a database may
	// hold files of several codecs, every file names its own.
	Compression string `toml:"compression"`
	// CompressionLevel is a level of the codec, from the fastest to the smallest: "fastest",
	// "better", "best" for S2 and "fastest", "default", "better", "best" for zstd. Unpacking
	// speed hardly depends on it; packing does. Empty means "fastest". See Levels of package
	// series.
	CompressionLevel string `toml:"compression_level"`
	// CompressionDelay is the time a changed full file waits before it is packed, 5 seconds by
	// default, so that close writes into one file pack it once.
	CompressionDelay time.Duration `toml:"compression_delay"`
	// CacheFiles is the number of unpacked files kept in memory, 16 by default; all open
	// databases together keep no more than the memory limit of package series allows.
	CacheFiles int `toml:"cache_files"`
	// Journal is "none" (the default) or "sync": every change goes to a write-ahead journal
	// first and survives a crash or a power loss.
	Journal string `toml:"journal"`
	// JournalSize is the size in bytes at which the journal is checkpointed, 64 MiB by
	// default.
	JournalSize int `toml:"journal_size"`
	// Prefetch is the number of packed files unpacked ahead of a sequential read.
	Prefetch int `toml:"-"` // NOTE: Runtime option, 0 is off, -1 is auto.
	// Log receives warnings and background errors.
	Log Logger `toml:"-"` // NOTE: Runtime option, <nil> discards messages.
}

// Status describes the files of a database, as [Database.Status] returns it.
type Status struct {
	// Path is the folder of the database.
	Path string
	// Files is the number of data files of the database.
	Files int
	// Packed is the number of data files packed with S2 or zstd.
	Packed int
	// Skipped is the number of files that could not be read or are not data files of this
	// database.
	Skipped int
	// Records is the number of stored records.
	Records int64
	// DataSize is the size of the records in bytes.
	DataSize int64 // NOTE: Size of the records before compression.
	// FileSize is the sum of the sizes of the data files.
	FileSize int64 // NOTE: Sum of file sizes; raw files are sparse, DiskSize is the real one.
	// DiskSize is the space the data files take on disk.
	DiskSize int64
	// Modified is the last change of a data file, or of the folder when it has no files.
	Modified time.Time
}

const (
	// ConfigName is the name of the configuration file in the folder of a database.
	ConfigName = "series.toml"
	// ModeReadOnly opens a database for reading; a write fails.
	ModeReadOnly Mode = syscall.O_RDONLY
	// ModeWriteOnly opens a database for writing; a read fails.
	ModeWriteOnly Mode = syscall.O_WRONLY
	// ModeReadWrite opens a database for reading and writing.
	ModeReadWrite Mode = syscall.O_RDWR
	// ModeCreate creates the database if its folder holds none; Config.RecordSize is required.
	ModeCreate Mode = syscall.O_CREAT
	// ModeExclusive, with ModeCreate, fails if the database exists.
	ModeExclusive Mode = syscall.O_EXCL
	// ModeTruncate removes all records on open.
	ModeTruncate Mode = syscall.O_TRUNC
	// ModeAccess masks the access part of a Mode: read-only, write-only or read-write.
	ModeAccess Mode = ModeReadOnly | ModeWriteOnly | ModeReadWrite
)

var _ Logger = NilLogger{}

// NilFreeFunc is the empty [FreeFunc] returned with an error.
func NilFreeFunc() {
}

// Debug discards the message.
func (self NilLogger) Debug(format string, arguments ...any) {
}

// Error discards the message.
func (self NilLogger) Error(format string, arguments ...any) {
}

// Info discards the message.
func (self NilLogger) Info(format string, arguments ...any) {
}

// Warn discards the message.
func (self NilLogger) Warn(format string, arguments ...any) {
}
