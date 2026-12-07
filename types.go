package series

import (
	"context"

	"github.com/ferrobit/go-series/latest"
	"github.com/ferrobit/go-series/types"
	"github.com/ferrobit/go-series/v5"
)

type Batch = types.Batch
type BenchmarkOptions = latest.BenchmarkOptions
type BenchmarkStep = latest.BenchmarkStep
type Config = types.Config
type Database = types.Database
type FreeFunc = types.FreeFunc
type GenerateFunc = latest.GenerateFunc
type Logger = types.Logger
type Mode = types.Mode
type NilLogger = types.NilLogger
type ProgressFunc = latest.ProgressFunc
type Slice = types.Slice
type Status = types.Status
type UUID = types.UUID

const (
	BenchmarkPhaseFill      = latest.BenchmarkPhaseFill
	BenchmarkPhaseMeasure   = latest.BenchmarkPhaseMeasure
	CompressionDefault      = latest.CompressionDefault
	CompressionNone         = latest.CompressionNone
	CompressionS2           = latest.CompressionS2
	CompressionZstd         = latest.CompressionZstd
	ConfigName              = types.ConfigName
	CurrentVersion          = latest.CurrentVersion
	DefaultCacheFiles       = latest.DefaultCacheFiles
	DefaultCompressionDelay = latest.DefaultCompressionDelay
	DefaultFileSize         = latest.DefaultFileSize
	DefaultJournalSize      = latest.DefaultJournalSize
	FilterColumns           = latest.FilterColumns
	FilterKeyColumn         = latest.FilterKeyColumn
	FilterNone              = latest.FilterNone
	JournalNone             = latest.JournalNone
	JournalSync             = latest.JournalSync
	LevelBest               = latest.LevelBest
	LevelBetter             = latest.LevelBetter
	LevelDefault            = latest.LevelDefault
	LevelFastest            = latest.LevelFastest
	ModeAccess              = types.ModeAccess
	ModeCreate              = types.ModeCreate
	ModeExclusive           = types.ModeExclusive
	ModeReadOnly            = types.ModeReadOnly
	ModeReadWrite           = types.ModeReadWrite
	ModeTruncate            = types.ModeTruncate
	ModeWriteOnly           = types.ModeWriteOnly
	OldestVersion           = v5.CurrentVersion // NOTE: The oldest format New still opens.
	PrefetchAuto            = latest.PrefetchAuto
	PrefetchNone            = latest.PrefetchNone
	TypeSize                = latest.TypeSize
	UUIDLength              = types.UUIDLength
	UUIDSize                = types.UUIDSize
)

func Benchmark(ctx context.Context, path string, options BenchmarkOptions,
	progressFunc ProgressFunc) (Config, error) {
	return latest.Benchmark(ctx, path, options, progressFunc)
}

func BenchmarkFileSizes() []int {
	return latest.BenchmarkFileSizes()
}

func DefaultConfig() Config {
	return latest.DefaultConfig()
}

func Filters() []int {
	return latest.Filters()
}

func Levels(compression string) []string {
	return latest.Levels(compression)
}

func MakeRawSlice(data []byte, size int) Slice {
	return types.MakeRawSlice(data, size)
}

func MakeSlice[T any](items []T) Slice {
	return types.MakeSlice(items)
}

func NewUUID() (UUID, error) {
	return types.NewUUID()
}

func NilFreeFunc() {
}

func ParseUUID(text string) (UUID, error) {
	return types.ParseUUID(text)
}

func ValidateConfig(config Config) error {
	return latest.ValidateConfig(config)
}
