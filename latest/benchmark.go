package latest

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"time"
)

// GenerateFunc fills the record number index of the test data of Benchmark, key first.
type GenerateFunc func(index int, record []byte)

// ProgressFunc receives every step of Benchmark.
type ProgressFunc func(step BenchmarkStep)

// BenchmarkOptions tells Benchmark what to measure. Zero fields take defaults.
type BenchmarkOptions struct {
	// Config is the configuration of the test databases; RecordSize is required.
	Config Config
	// DataSize is the size of the test data in bytes, DefaultBenchmarkData by default.
	DataSize int64
	// FileSizes are the file sizes to measure, BenchmarkFileSizes by default.
	FileSizes []int
	// MaxPrefetch is the largest prefetch to measure, twice the number of cores by default.
	MaxPrefetch int
	// Passes is the number of read passes of every step, DefaultBenchmarkPasses by default.
	Passes int
	// Extra is the share of steps measured after the best one before the search stops,
	// DefaultBenchmarkExtra by default.
	Extra float64
	// Generate fills the test records; by default keys grow by one and the fields are pseudo-random.
	Generate GenerateFunc
}

// BenchmarkStep is one step of Benchmark: a filled test database or a measured prefetch.
type BenchmarkStep struct {
	// Phase is BenchmarkPhaseFill or BenchmarkPhaseMeasure.
	Phase string `json:"phase"`
	// FileSize is the file size of the test database.
	FileSize int `json:"fileSize"`
	// Prefetch is the measured prefetch.
	Prefetch int `json:"prefetch"`
	// CacheFiles is the cache of the measured step, twice the prefetch and at least 2.
	CacheFiles int `json:"cacheFiles"`
	// Throughput is the median read speed of the passes in MB of records per second.
	Throughput float64 `json:"throughput"`
	// Records is the median read speed of the passes in records per second.
	Records float64 `json:"records"`
	// Ratio is the size of the records divided by the size of the files on disk.
	Ratio float64 `json:"ratio"`
	// Best tells that the step is the fastest so far.
	Best bool `json:"best"`
	// Passes are the read speeds of every pass in MB of records per second.
	Passes []float64 `json:"passes"`
	// Elapsed is the time of the step in seconds.
	Elapsed float64 `json:"elapsed"`
}

type benchmarkState struct {
	ctx          context.Context
	options      BenchmarkOptions
	progressFunc ProgressFunc
	buffer       []byte
	best         BenchmarkStep
}

const (
	// DefaultBenchmarkExtra is the default share of extra prefetch steps measured after the best one.
	DefaultBenchmarkExtra = 1.0 / 3
	// BenchmarkChunk is the number of records Benchmark writes at a time.
	BenchmarkChunk = 8192
	// BenchmarkPhaseFill is the phase of a step that fills a test database.
	BenchmarkPhaseFill = "fill"
	// BenchmarkPhaseMeasure is the phase of a step that measures reads.
	BenchmarkPhaseMeasure = "measure"
	// BenchmarkPrefix starts the names of the temporary folders of Benchmark.
	BenchmarkPrefix = ".benchmark-"
	// DefaultBenchmarkData is the default size of the test data of Benchmark, 256 MiB.
	DefaultBenchmarkData = 256 << 20
	// DefaultBenchmarkPasses is the default number of read passes of every step.
	DefaultBenchmarkPasses = 3
)

// Benchmark measures sequential reads in the folder path for every file size and prefetch of
// options and returns options.Config with the fastest FileSize, Prefetch and CacheFiles. It fills a
// test database for each file size and removes it afterwards. On Linux it drops the test files from
// the page cache before every pass; elsewhere it measures warm reads. progressFunc, if not nil,
// receives every step. Cancel ctx to stop it.
func Benchmark(ctx context.Context, path string, options BenchmarkOptions,
	progressFunc ProgressFunc) (Config, error) {
	result, err := internalBenchmark(ctx, path, options, progressFunc)
	if err != nil {
		return Config{}, fmt.Errorf("series.Benchmark failed: %w", err)
	}
	return result, nil
}

// BenchmarkFileSizes returns the file sizes Benchmark measures by default: from a quarter to four
// times DefaultFileSize.
func BenchmarkFileSizes() []int {
	return []int{DefaultFileSize / 4, DefaultFileSize / 2, DefaultFileSize, 2 * DefaultFileSize,
		4 * DefaultFileSize}
}

// DefaultConfig returns the recommended configuration: 2 MiB files, the default codec at its
// default level (misa77ec at its best level, S2 at its fastest without cgo), no journal,
// automatic prefetch. Set RecordSize before creating a database.
func DefaultConfig() Config {
	return Config{Version: CurrentVersion, FileSize: DefaultFileSize, BatchTimeout: DefaultTimeout,
		Compression: DefaultCompression(), CompressionLevel: DefaultLevel(CompressionDefault),
		CompressionDelay: DefaultCompressionDelay, CacheFiles: DefaultCacheFiles,
		Journal: JournalNone, JournalSize: DefaultJournalSize, Prefetch: PrefetchAuto}
}

// ValidateConfig checks a configuration without opening a database: no negative sizes, a valid
// prefetch, a known codec with one of its levels and a known journal mode.
func ValidateConfig(config Config) error {
	if config.FileSize < 0 || config.RecordSize < 0 || config.BatchSize < 0 ||
		config.BatchCount < 0 || config.BatchTimeout < 0 || config.CompressionDelay < 0 ||
		config.CacheFiles < 0 || config.JournalSize < 0 {
		return errors.New("negative config value")
	} else if config.Prefetch < PrefetchAuto {
		return fmt.Errorf("invalid prefetch (%v)", config.Prefetch)
	} else if config.RecordSize > 0 && config.FileSize > 0 && config.FileSize < config.RecordSize {
		return fmt.Errorf("file size is less than record size (%v)", config.FileSize)
	} else if err := applyCompression(&config, Config{}); err != nil {
		return fmt.Errorf("failed to check compression config: %w", err)
	} else if err = applyJournal(&config, Config{}); err != nil {
		return fmt.Errorf("failed to check journal config: %w", err)
	}
	return nil
}

func internalBenchmark(ctx context.Context, path string, options BenchmarkOptions,
	progressFunc ProgressFunc) (Config, error) {
	state := makeBenchmarkState(ctx, options, progressFunc)
	if err := ValidateConfig(state.options.Config); err != nil {
		return Config{}, fmt.Errorf("failed to validate config: %w", err)
	} else if state.options.Config.RecordSize < KeySize {
		return Config{}, fmt.Errorf("record size is less than key size (%v)",
			state.options.Config.RecordSize)
	}
	if err := removeStale(path); err != nil {
		return Config{}, fmt.Errorf("failed to remove stale benchmark directories: %w", err)
	}
	root, err := os.MkdirTemp(path, BenchmarkPrefix)
	if err != nil {
		return Config{}, fmt.Errorf("failed to create benchmark directory in '%v': %w", path, err)
	}
	defer os.RemoveAll(root)
	for _, fileSize := range state.options.FileSizes {
		target := filepath.Join(root, strconv.Itoa(fileSize))
		// NOTE: Only one test database stays on disk at a time.
		err = errors.Join(state.measureFileSize(target, fileSize), os.RemoveAll(target))
		if err != nil {
			return Config{}, fmt.Errorf("failed to measure file size %v: %w", fileSize, err)
		}
	}
	result := state.options.Config
	result.FileSize, result.Prefetch = state.best.FileSize, state.best.Prefetch
	if state.best.Prefetch > 0 {
		result.CacheFiles = 2 * state.best.Prefetch
	}
	return result, nil
}

func defaultGenerate(index int, record []byte) {
	binary.NativeEndian.PutUint64(record, uint64(index+1))
	value := uint64(index)*2654435761 ^ uint64(index>>7)
	for offset := KeySize; offset+KeySize <= len(record); offset += KeySize {
		binary.NativeEndian.PutUint64(record[offset:], uint64(index)+value%251)
		value /= 251
	}
}

func directorySize(path string) (int64, error) {
	entries, err := os.ReadDir(path)
	if err != nil {
		return 0, fmt.Errorf("failed to read directory '%v': %w", path, err)
	}
	result := int64(0)
	for _, entry := range entries {
		if _, ok := parseFileName(entry.Name()); !ok {
			continue
		} else if info, err := entry.Info(); err != nil {
			return 0, fmt.Errorf("failed to stat '%v': %w", entry.Name(), err)
		} else {
			result += info.Size()
		}
	}
	return result, nil
}

func dropDirectoryCache(path string) error {
	entries, err := os.ReadDir(path)
	if err != nil {
		return fmt.Errorf("failed to read directory '%v': %w", path, err)
	}
	for _, entry := range entries {
		if _, ok := parseFileName(entry.Name()); !ok {
			continue
		} else if err = dropCache(filepath.Join(path, entry.Name())); err != nil {
			return fmt.Errorf("failed to drop cache of '%v': %w", entry.Name(), err)
		}
	}
	return nil
}

func median(values []float64) float64 {
	sorted := slices.Sorted(slices.Values(values))
	if count := len(sorted); count == 0 {
		return 0
	} else if count%2 == 1 {
		return sorted[count/2]
	} else {
		return (sorted[count/2-1] + sorted[count/2]) / 2
	}
}

func removeStale(path string) error {
	// NOTE: A killed process leaves its test database behind; one benchmark runs per folder.
	names, err := filepath.Glob(filepath.Join(path, BenchmarkPrefix+"*"))
	if err != nil {
		return fmt.Errorf("failed to list '%v': %w", path, err)
	}
	for _, name := range names {
		if err = os.RemoveAll(name); err != nil {
			return fmt.Errorf("failed to remove '%v': %w", name, err)
		}
	}
	return nil
}

func syncDirectory(path string) error {
	entries, err := os.ReadDir(path)
	if err != nil {
		return fmt.Errorf("failed to read directory '%v': %w", path, err)
	}
	for _, entry := range entries {
		if _, ok := parseFileName(entry.Name()); !ok {
			continue
		} else if err = syncPath(filepath.Join(path, entry.Name())); err != nil {
			return fmt.Errorf("failed to sync '%v': %w", entry.Name(), err)
		}
	}
	return nil
}

func makeBenchmarkState(ctx context.Context, options BenchmarkOptions,
	progressFunc ProgressFunc) *benchmarkState {
	if options.DataSize <= 0 {
		options.DataSize = DefaultBenchmarkData
	}
	if len(options.FileSizes) == 0 {
		options.FileSizes = BenchmarkFileSizes()
	}
	if options.MaxPrefetch <= 0 {
		options.MaxPrefetch = 2 * runtime.NumCPU()
	}
	if options.Passes <= 0 {
		options.Passes = DefaultBenchmarkPasses
	}
	if options.Extra <= 0 {
		options.Extra = DefaultBenchmarkExtra
	}
	if options.Generate == nil {
		options.Generate = defaultGenerate
	}
	if progressFunc == nil {
		progressFunc = func(BenchmarkStep) {}
	}
	return &benchmarkState{ctx: ctx, options: options, progressFunc: progressFunc}
}

func (self *benchmarkState) measureFileSize(path string, fileSize int) error {
	ratio, err := self.fill(path, fileSize)
	if err != nil {
		return fmt.Errorf("failed to fill database '%v': %w", path, err)
	}
	self.progressFunc(BenchmarkStep{Phase: BenchmarkPhaseFill, FileSize: fileSize, Ratio: ratio})
	best, bestPrefetch := 0.0, 0
	for prefetch := 0; prefetch <= self.options.MaxPrefetch; prefetch++ {
		step := BenchmarkStep{Phase: BenchmarkPhaseMeasure, FileSize: fileSize,
			Prefetch: prefetch, CacheFiles: max(2*prefetch, 2), Ratio: ratio}
		if err = self.measure(path, &step); err != nil {
			return fmt.Errorf("failed to measure prefetch %v: %w", prefetch, err)
		} else if step.Throughput > self.best.Throughput {
			step.Best, self.best = true, step
		}
		self.progressFunc(step)
		if step.Throughput > best {
			best, bestPrefetch = step.Throughput, prefetch
		}
		// NOTE: After the best step the search runs Extra of the steps taken to reach it, and
		// prefetch 1 rarely helps packed files, so the search never stops before 2.
		extra := max(int(math.Ceil(float64(bestPrefetch+1)*self.options.Extra)), 1)
		if prefetch >= 2 && prefetch-bestPrefetch >= extra {
			break
		}
	}
	return nil
}

func (self *benchmarkState) fill(path string, fileSize int) (float64, error) {
	config := self.options.Config
	config.FileSize, config.BatchSize = fileSize, 0
	database, freeFunc, err := New(path, ModeReadWrite|ModeCreate|ModeExclusive, config)
	defer freeFunc()
	if err != nil {
		return 0, fmt.Errorf("failed to create database: %w", err)
	}
	recordSize := config.RecordSize
	count := int(self.options.DataSize / int64(recordSize))
	chunk := BenchmarkChunk
	if size := chunk * recordSize; len(self.buffer) < size {
		self.buffer = make([]byte, size)
	}
	for index := 0; index < count; index += chunk {
		length := min(chunk, count-index)
		data := self.buffer[:length*recordSize]
		for offset := range length {
			self.options.Generate(index+offset, data[offset*recordSize:(offset+1)*recordSize])
		}
		if err = self.ctx.Err(); err != nil {
			return 0, fmt.Errorf("failed to fill records: %w", err)
		} else if err = database.Write(MakeRawSlice(data, recordSize)); err != nil {
			return 0, fmt.Errorf("failed to write records at %v: %w", index, err)
		}
	}
	if err = database.Sync(); err != nil {
		return 0, fmt.Errorf("failed to sync database: %w", err)
	}
	compressing := database.Config().Compression != CompressionNone
	freeFunc()
	// NOTE: Packed files are written without fsync; dirty pages would survive a cache drop.
	if err = syncDirectory(path); err != nil {
		return 0, fmt.Errorf("failed to sync data files: %w", err)
	} else if !compressing {
		return 1, nil
	} else if size, err := directorySize(path); err != nil {
		return 0, fmt.Errorf("failed to get database size: %w", err)
	} else if size == 0 {
		return 0, errors.New("empty database")
	} else {
		return float64(count*recordSize) / float64(size), nil
	}
}

func (self *benchmarkState) measure(path string, step *BenchmarkStep) error {
	start, records := time.Now(), make([]float64, 0, self.options.Passes)
	step.Passes = make([]float64, 0, self.options.Passes)
	for range self.options.Passes {
		if err := self.ctx.Err(); err != nil {
			return fmt.Errorf("failed to start pass: %w", err)
		} else if err = dropDirectoryCache(path); err != nil {
			return fmt.Errorf("failed to drop page cache: %w", err)
		} else if size, elapsed, err := self.pass(path, step); err != nil {
			return fmt.Errorf("failed to read database: %w", err)
		} else {
			step.Passes = append(step.Passes, float64(size)/elapsed.Seconds()/1e6)
			records = append(records, float64(size/self.options.Config.RecordSize)/elapsed.Seconds())
		}
	}
	step.Throughput, step.Records = median(step.Passes), median(records)
	step.Elapsed = time.Since(start).Seconds()
	return nil
}

func (self *benchmarkState) pass(path string, step *BenchmarkStep) (int, time.Duration, error) {
	// NOTE: Opening reads every file header, so the open belongs to the measured time.
	start := time.Now()
	database, freeFunc, err := New(path, ModeReadOnly, Config{Prefetch: step.Prefetch,
		CacheFiles: step.CacheFiles})
	defer freeFunc()
	if err != nil {
		return 0, 0, fmt.Errorf("failed to open database: %w", err)
	}
	recordSize := self.options.Config.RecordSize
	count := len(self.buffer) / recordSize
	target := MakeRawSlice(self.buffer[:count*recordSize], recordSize)
	result := 0
	for key := uint64(0); ; {
		read, err := database.Read(key, target)
		if err != nil {
			return 0, 0, fmt.Errorf("failed to read records from %v: %w", key, err)
		}
		result += read * recordSize
		if read < count {
			break
		}
		key = binary.NativeEndian.Uint64(target.Data()[(read-1)*recordSize:]) + 1
	}
	freeFunc()
	return result, time.Since(start), nil
}
