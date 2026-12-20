package latest

import (
	"context"
	"encoding/binary"
	"flag"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"

	"github.com/BurntSushi/toml"
	"github.com/ferrobit/go-series/internal/misa77"
	"github.com/stretchr/testify/require"
)

const (
	QuoteSize = int(unsafe.Sizeof(testTick{}))
	modeNew   = ModeReadWrite | ModeCreate | ModeExclusive
)

var (
	benchCache    = flag.Int("bench.cache", 0, "series benchmark cache files (0 is default)")
	benchPrefetch = flag.Int("bench.prefetch", 3, "series benchmark prefetch files (-1 is auto)")
	packedConfig  = Config{Compression: CompressionZstd}
)

type foreignBatch struct{}

type testLogger struct {
	mutex    sync.Mutex
	messages []string
}

type tickWalk struct {
	state uint64
	time  uint64
	price int64
}

var (
	_ Batch  = foreignBatch{}
	_ Logger = &testLogger{}
)

func (self foreignBatch) Flush() error {
	return nil
}

func (self foreignBatch) Free() {
}

func (self *testLogger) Debug(format string, arguments ...any) {
	self.add("DEBUG", format, arguments)
}

func (self *testLogger) Error(format string, arguments ...any) {
	self.add("ERROR", format, arguments)
}

func (self *testLogger) Info(format string, arguments ...any) {
	self.add("INFO", format, arguments)
}

func (self *testLogger) Panic(format string, arguments ...any) {
	self.add("PANIC", format, arguments)
}

func (self *testLogger) Warn(format string, arguments ...any) {
	self.add("WARN", format, arguments)
}

func (self *testLogger) add(level string, format string, arguments []any) {
	self.mutex.Lock()
	defer self.mutex.Unlock()
	self.messages = append(self.messages, level+" "+fmt.Sprintf(format, arguments...))
}

func (self *testLogger) text() string {
	self.mutex.Lock()
	defer self.mutex.Unlock()
	return strings.Join(self.messages, "\n")
}

func internalOf(instance Database) *database {
	return instance.(*database)
}

func availableCodecs(codecs ...string) []string {
	if misa77.Available {
		return codecs
	}
	return slices.DeleteFunc(slices.Clone(codecs), func(codec string) bool {
		return codec == CompressionMisa77 || codec == CompressionMisa77EC
	})
}

func makeQuotes(keys ...uint64) []testTick {
	result := make([]testTick, len(keys))
	for index, key := range keys {
		result[index].Time = testNewTime(key, 0)
		result[index].Price = testPrice{Ask: testDouble(key), Bid: testDouble(key) / 2}
	}
	return result
}

func crashDatabase(engine *database) {
	engine.stopCompactor()
	engine.lockWrite()
	defer engine.locker.Unlock()
	engine.closeJournal()
	for index := range engine.files {
		if file := &engine.files[index]; !file.packed {
			file.freeFunc()
			file.freeFunc = NilFreeFunc
		}
	}
	engine.files = nil
	// NOTE: A crash ends the process: no pack of it lands later over the files of the next owner,
	// and the shared pool forgets it.
	engine.storers.Wait()
	pool.leave(engine)
	engine.unlockDatabase()
}

func dataNames(t *testing.T, path string) []string {
	entries, err := os.ReadDir(path)
	require.NoError(t, err)
	result := []string{}
	for _, entry := range entries {
		if _, ok := parseFileName(entry.Name()); ok {
			result = append(result, entry.Name())
		}
	}
	return result
}

func countRecords(tb testing.TB, database Database) int {
	recordSize, result := database.Config().RecordSize, 0
	buffer := make([]byte, 4096*recordSize)
	for key := uint64(0); ; {
		count, err := database.Read(key, MakeRawSlice(buffer, recordSize))
		require.NoError(tb, err)
		if result += count; count < 4096 {
			return result
		}
		key = binary.NativeEndian.Uint64(buffer[(count-1)*recordSize:]) + 1
	}
}

func readAll(t *testing.T, database Database) []testTick {
	result := make([]testTick, countRecords(t, database)+1)
	count, err := database.Read(0, MakeSlice(result))
	require.NoError(t, err)
	require.Equal(t, len(result)-1, count)
	require.NoError(t, database.Check())
	return result[:count]
}

func writeRaw(t *testing.T, path string, size, head int, keys ...uint64) {
	data, uuid := make([]byte, HeaderSize+size), readUUID(t, path)
	binary.NativeEndian.PutUint64(data, HeaderMagic)
	binary.NativeEndian.PutUint64(data[CountOffset:], uint64(len(keys)))
	copy(data[UUIDOffset:], uuid[:])
	for index := range head {
		binary.NativeEndian.PutUint64(data[HeaderSize+index*QuoteSize:], HeadKey)
	}
	copy(data[HeaderSize+head*QuoteSize:], MakeSlice(makeQuotes(keys...)).Data())
	require.NoError(t, os.WriteFile(filepath.Join(path, makeFileName(keys[0])), data, 0o644))
}

func headerCounts(t *testing.T, path string) []uint64 {
	result := []uint64{}
	for _, name := range dataNames(t, path) {
		data, err := os.ReadFile(filepath.Join(path, name))
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(data), HeaderSize)
		result = append(result, binary.NativeEndian.Uint64(data[CountOffset:]))
	}
	return result
}

func readUUID(t *testing.T, path string) UUID {
	var config Config
	_, err := toml.DecodeFile(filepath.Join(path, ConfigName), &config)
	require.NoError(t, err)
	result, err := ParseUUID(config.UUID)
	require.NoError(t, err)
	return result
}

func quoteKeys(quotes []testTick) []uint64 {
	result := make([]uint64, len(quotes))
	for index := range quotes {
		result[index] = quotes[index].Time.Microsecond()
	}
	return result
}

func benchmarkBatch(b *testing.B, batch int, config Config) {
	config.RecordSize = QuoteSize
	database, freeFunc, err := New(diskDir(b), modeNew, config)
	defer freeFunc()
	require.NoError(b, err)
	buffer, bufferFunc, err := database.NewBatch()
	defer bufferFunc()
	require.NoError(b, err)
	source, walk := make([]testTick, batch), makeTickWalk()
	b.SetBytes(int64(batch * QuoteSize))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		for index := range source {
			source[index] = walk.next()
		}
		if err := database.WriteBatch(buffer, MakeSlice(source)); err != nil {
			b.Fatal(err)
		}
	}
	require.NoError(b, buffer.Flush())
	b.ReportMetric(float64(b.N*batch)/b.Elapsed().Seconds(), "records/s")
}

func benchmarkCold(b *testing.B, batch int, config Config) {
	config.RecordSize = QuoteSize
	if config.CacheFiles == 0 {
		config.CacheFiles = *benchCache
	}
	path := diskDir(b)
	{
		database, freeFunc, err := New(path, modeNew, config)
		defer freeFunc()
		require.NoError(b, err)
		fillTicks(b, database, 64*(DefaultFileSize/QuoteSize), 1)
		freeFunc()
	}
	database, freeFunc, err := New(path, ModeReadOnly, config)
	defer freeFunc()
	require.NoError(b, err)
	engine, target := internalOf(database), make([]testTick, batch)
	b.SetBytes(int64(countRecords(b, database) * QuoteSize))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		b.StopTimer()
		evictDatabase(b, engine)
		b.StartTimer()
		for cursor := uint64(0); ; {
			count, err := database.Read(cursor, MakeSlice(target))
			if err != nil {
				b.Fatal(err)
			} else if count < batch {
				break
			}
			cursor = target[count-1].Time.Microsecond() + 1
		}
	}
	b.ReportMetric(float64(b.N*countRecords(b, database))/b.Elapsed().Seconds(), "records/s")
}

func benchmarkMerge(b *testing.B, batch int, config Config) {
	config.RecordSize = QuoteSize
	path := diskDir(b)
	database, freeFunc, err := New(path, modeNew, config)
	defer freeFunc()
	require.NoError(b, err)
	count := 16 * (DefaultFileSize / QuoteSize)
	fillTicks(b, database, count, 2)
	source, walk := make([]testTick, batch), makeTickWalk()
	cursor, limit := uint64(0), uint64(2*count)
	b.SetBytes(int64(batch * QuoteSize))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if cursor+uint64(batch) > limit {
			cursor = 0
		}
		for index := range source {
			cursor++
			source[index] = walk.tick(cursor)
		}
		if err := database.Write(MakeSlice(source)); err != nil {
			b.Fatal(err)
		}
	}
	reportStorage(b, database, path, batch)
}

func benchmarkRead(b *testing.B, batch int, config Config) {
	config.RecordSize = QuoteSize
	if config.CacheFiles == 0 {
		config.CacheFiles = *benchCache
	}
	path := diskDir(b)
	database, freeFunc, err := New(path, modeNew, config)
	defer freeFunc()
	require.NoError(b, err)
	fillTicks(b, database, 64*(DefaultFileSize/QuoteSize), 1)
	target := make([]testTick, batch)
	cursor := uint64(0)
	b.SetBytes(int64(batch * QuoteSize))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		count, err := database.Read(cursor, MakeSlice(target))
		if err != nil {
			b.Fatal(err)
		} else if count < batch {
			cursor = 0
		} else {
			cursor = target[count-1].Time.Microsecond() + 1
		}
	}
	reportStorage(b, database, path, batch)
}

func benchmarkWrite(b *testing.B, batch int, config Config) {
	config.RecordSize = QuoteSize
	path := diskDir(b)
	database, freeFunc, err := New(path, modeNew, config)
	defer freeFunc()
	require.NoError(b, err)
	source, walk := make([]testTick, batch), makeTickWalk()
	b.SetBytes(int64(batch * QuoteSize))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		for index := range source {
			source[index] = walk.next()
		}
		if err := database.Write(MakeSlice(source)); err != nil {
			b.Fatal(err)
		}
	}
	reportStorage(b, database, path, batch)
}

func diskDir(tb testing.TB) string {
	path, err := os.MkdirTemp(".", ".series-")
	require.NoError(tb, err)
	tb.Cleanup(func() { _ = os.RemoveAll(path) })
	return path
}

func evictDatabase(tb testing.TB, engine *database) {
	engine.lockWrite()
	defer engine.locker.Unlock()
	engine.cache.Lock()
	defer engine.cache.Unlock()
	for index := range engine.files {
		file := &engine.files[index]
		if file.packed {
			engine.releaseFile(file)
		} else {
			require.NoError(tb, syscall.Madvise(file.data, syscall.MADV_DONTNEED))
		}
		handle, err := os.Open(engine.dataPath(file.name))
		require.NoError(tb, err)
		_, _, errno := syscall.Syscall6(syscall.SYS_FADVISE64, handle.Fd(), 0, 0, 4, 0, 0)
		require.NoError(tb, handle.Close())
		require.Zero(tb, errno)
	}
}

func loadedFiles(engine *database) int {
	engine.cache.Lock()
	defer engine.cache.Unlock()
	if engine.packer == nil {
		return 0
	}
	return engine.packer.loaded
}

func fillDatabase(tb testing.TB, database Database, count int, step uint64) {
	source := make([]testTick, 1<<16)
	for key := uint64(0); count > 0; count -= len(source) {
		source = source[:min(len(source), count)]
		for index := range source {
			key += step
			source[index].Time = testNewTime(key, 0)
			source[index].Price = testPrice{Ask: testDouble(key), Bid: testDouble(key) / 2}
		}
		require.NoError(tb, database.Write(MakeSlice(source)))
	}
}

func fillTicks(b *testing.B, database Database, count int, step uint64) {
	source, walk := make([]testTick, 1<<16), makeTickWalk()
	for key := uint64(0); count > 0; count -= len(source) {
		source = source[:min(len(source), count)]
		for index := range source {
			key += step
			source[index] = walk.tick(key)
		}
		require.NoError(b, database.Write(MakeSlice(source)))
	}
}

func reportStorage(b *testing.B, database Database, path string, batch int) {
	b.ReportMetric(float64(b.N*batch)/b.Elapsed().Seconds(), "records/s")
	b.StopTimer()
	require.NoError(b, database.Sync())
	entries, err := os.ReadDir(path)
	require.NoError(b, err)
	size := int64(0)
	for _, entry := range entries {
		if _, ok := parseFileName(entry.Name()); ok {
			info, err := entry.Info()
			require.NoError(b, err)
			size += info.Sys().(*syscall.Stat_t).Blocks * 512
		}
	}
	if size != 0 {
		b.ReportMetric(float64(countRecords(b, database)*QuoteSize)/float64(size), "ratio")
	}
}

func makeTickWalk() *tickWalk {
	return &tickWalk{state: 0x9e3779b97f4a7c15, time: 1_700_000_000_000_000, price: 108_000}
}

func (self *tickWalk) next() testTick {
	self.time += 1 + self.random()%250_000
	return self.tick(self.time)
}

func (self *tickWalk) random() uint64 {
	self.state ^= self.state << 13
	self.state ^= self.state >> 7
	self.state ^= self.state << 17
	return self.state
}

func (self *tickWalk) tick(key uint64) testTick {
	self.price += int64(self.random()%7) - 3
	spread := int64(1 + self.random()%15)
	return testTick{Time: testNewTime(key, 0), Price: testPrice{
		Ask: testDouble(self.price+spread) / 100_000, Bid: testDouble(self.price) / 100_000}}
}

func BenchmarkBatchJournal_Small(b *testing.B) {
	benchmarkBatch(b, 1, Config{Compression: CompressionNone, Journal: JournalSync})
}

func BenchmarkBatch_Large(b *testing.B) {
	benchmarkBatch(b, 4096, Config{Compression: CompressionNone})
}

func BenchmarkBatch_Medium(b *testing.B) {
	benchmarkBatch(b, 64, Config{Compression: CompressionNone})
}

func BenchmarkBatch_Small(b *testing.B) {
	benchmarkBatch(b, 1, Config{Compression: CompressionNone})
}

func BenchmarkColdFilterS2_Huge(b *testing.B) {
	benchmarkCold(b, 65536, Config{Compression: CompressionS2, Filter: FilterColumns})
}

func BenchmarkColdPrefetchPacked_Huge(b *testing.B) {
	benchmarkCold(b, 65536, Config{Compression: CompressionZstd, Prefetch: *benchPrefetch})
}

func BenchmarkColdPrefetchS2_Huge(b *testing.B) {
	benchmarkCold(b, 65536, Config{Compression: CompressionS2, Prefetch: *benchPrefetch})
}

func BenchmarkColdPrefetch_Huge(b *testing.B) {
	benchmarkCold(b, 65536, Config{Compression: CompressionNone, Prefetch: *benchPrefetch})
}

func BenchmarkColdPrefetch_Large(b *testing.B) {
	benchmarkCold(b, 4096, Config{Compression: CompressionNone, Prefetch: *benchPrefetch})
}

func BenchmarkColdPrefetch_Small(b *testing.B) {
	benchmarkCold(b, 16, Config{Compression: CompressionNone, Prefetch: *benchPrefetch})
}

func BenchmarkColdPacked_Huge(b *testing.B) {
	benchmarkCold(b, 65536, Config{Compression: CompressionZstd})
}

func BenchmarkColdS2_Huge(b *testing.B) {
	benchmarkCold(b, 65536, Config{Compression: CompressionS2})
}

func BenchmarkCold_Huge(b *testing.B) {
	benchmarkCold(b, 65536, Config{Compression: CompressionNone})
}

func BenchmarkCold_Large(b *testing.B) {
	benchmarkCold(b, 4096, Config{Compression: CompressionNone})
}

func BenchmarkCold_Small(b *testing.B) {
	benchmarkCold(b, 16, Config{Compression: CompressionNone})
}

func BenchmarkMergePacked_Large(b *testing.B) {
	benchmarkMerge(b, 4096, packedConfig)
}

func BenchmarkMergePacked_Medium(b *testing.B) {
	benchmarkMerge(b, 64, packedConfig)
}

func BenchmarkMerge_Large(b *testing.B) {
	benchmarkMerge(b, 4096, Config{Compression: CompressionNone})
}

func BenchmarkMerge_Medium(b *testing.B) {
	benchmarkMerge(b, 64, Config{Compression: CompressionNone})
}

func BenchmarkReadCached_Huge(b *testing.B) {
	benchmarkRead(b, 65536, Config{Compression: CompressionZstd, CacheFiles: 64})
}

func BenchmarkReadCached_Small(b *testing.B) {
	benchmarkRead(b, 1, Config{Compression: CompressionZstd, CacheFiles: 64})
}

func BenchmarkReadFilterPacked_Huge(b *testing.B) {
	benchmarkRead(b, 65536, Config{Compression: CompressionZstd, Filter: FilterColumns})
}

func BenchmarkReadFilterMisa77_Huge(b *testing.B) {
	benchmarkRead(b, 65536, Config{Compression: CompressionMisa77EC,
		CompressionLevel: LevelFastest, Filter: FilterKeyColumn})
}

func BenchmarkReadFilterS2_Huge(b *testing.B) {
	benchmarkRead(b, 65536, Config{Compression: CompressionS2, Filter: FilterColumns})
}

func BenchmarkReadPrefetchPacked_Huge(b *testing.B) {
	config := packedConfig
	config.Prefetch = *benchPrefetch
	benchmarkRead(b, 65536, config)
}

func BenchmarkReadPrefetchS2_Huge(b *testing.B) {
	benchmarkRead(b, 65536, Config{Compression: CompressionS2, Prefetch: *benchPrefetch})
}

func BenchmarkReadPacked_Huge(b *testing.B) {
	benchmarkRead(b, 65536, packedConfig)
}

func BenchmarkReadPacked_Large(b *testing.B) {
	benchmarkRead(b, 4096, packedConfig)
}

func BenchmarkReadPacked_Medium(b *testing.B) {
	benchmarkRead(b, 64, packedConfig)
}

func BenchmarkReadPacked_Small(b *testing.B) {
	benchmarkRead(b, 1, packedConfig)
}

func BenchmarkReadS2_Huge(b *testing.B) {
	benchmarkRead(b, 65536, Config{Compression: CompressionS2})
}

func BenchmarkReadS2_Small(b *testing.B) {
	benchmarkRead(b, 1, Config{Compression: CompressionS2})
}

func BenchmarkRead_Huge(b *testing.B) {
	benchmarkRead(b, 65536, Config{Compression: CompressionNone})
}

func BenchmarkRead_Large(b *testing.B) {
	benchmarkRead(b, 4096, Config{Compression: CompressionNone})
}

func BenchmarkRead_Medium(b *testing.B) {
	benchmarkRead(b, 64, Config{Compression: CompressionNone})
}

func BenchmarkRead_Small(b *testing.B) {
	benchmarkRead(b, 1, Config{Compression: CompressionNone})
}

func BenchmarkWriteFilterS2_Huge(b *testing.B) {
	benchmarkWrite(b, 65536, Config{Compression: CompressionS2, Filter: FilterColumns})
}

func BenchmarkWriteJournal_Huge(b *testing.B) {
	benchmarkWrite(b, 65536, Config{Compression: CompressionNone, Journal: JournalSync})
}

func BenchmarkWriteJournal_Large(b *testing.B) {
	benchmarkWrite(b, 4096, Config{Compression: CompressionNone, Journal: JournalSync})
}

func BenchmarkWriteJournal_Small(b *testing.B) {
	benchmarkWrite(b, 1, Config{Compression: CompressionNone, Journal: JournalSync})
}

func BenchmarkWritePacked_Huge(b *testing.B) {
	benchmarkWrite(b, 65536, packedConfig)
}

func BenchmarkWritePacked_Large(b *testing.B) {
	benchmarkWrite(b, 4096, packedConfig)
}

func BenchmarkWritePacked_Medium(b *testing.B) {
	benchmarkWrite(b, 64, packedConfig)
}

func BenchmarkWritePacked_Small(b *testing.B) {
	benchmarkWrite(b, 1, packedConfig)
}

func BenchmarkWriteS2_Huge(b *testing.B) {
	benchmarkWrite(b, 65536, Config{Compression: CompressionS2})
}

func BenchmarkWriteS2_Small(b *testing.B) {
	benchmarkWrite(b, 1, Config{Compression: CompressionS2})
}

func BenchmarkWrite_Huge(b *testing.B) {
	benchmarkWrite(b, 65536, Config{Compression: CompressionNone})
}

func BenchmarkWrite_Large(b *testing.B) {
	benchmarkWrite(b, 4096, Config{Compression: CompressionNone})
}

func BenchmarkWrite_Medium(b *testing.B) {
	benchmarkWrite(b, 64, Config{Compression: CompressionNone})
}

func BenchmarkWrite_Small(b *testing.B) {
	benchmarkWrite(b, 1, Config{Compression: CompressionNone})
}

func TestBatch_Allocations(t *testing.T) {
	database, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: QuoteSize,
		BatchTimeout: time.Hour})
	defer freeFunc()
	require.NoError(t, err)
	batch, batchFunc, err := database.NewBatch()
	defer batchFunc()
	require.NoError(t, err)
	source := makeQuotes(1)
	key := uint64(0)
	allocations := testing.AllocsPerRun(1000, func() {
		key++
		source[0].Time = testNewTime(key, 0)
		if err := database.WriteBatch(batch, MakeSlice(source)); err != nil {
			panic(err)
		}
	})
	require.Zero(t, allocations)
	require.NoError(t, batch.Flush())
	require.Equal(t, 1001, countRecords(t, database))
}

func TestBatch_Foreign(t *testing.T) {
	t.Parallel()
	first, firstFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: QuoteSize})
	defer firstFunc()
	require.NoError(t, err)
	second, secondFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: QuoteSize})
	defer secondFunc()
	require.NoError(t, err)
	batch, batchFunc, err := second.NewBatch()
	defer batchFunc()
	require.NoError(t, err)
	require.Error(t, first.WriteBatch(batch, MakeSlice(makeQuotes(1))))
	_, err = first.ReadBatch(batch, 0, MakeSlice(make([]testTick, 1)))
	require.Error(t, err)
	require.Error(t, first.WriteBatch(foreignBatch{}, MakeSlice(makeQuotes(1))))
	require.NoError(t, first.WriteBatch((*recordBatch)(nil), MakeSlice(makeQuotes(1))))
	require.Equal(t, 1, countRecords(t, first))
}

func TestBatch_Write(t *testing.T) {
	t.Parallel()
	path := t.TempDir()
	database, freeFunc, err := New(path, modeNew, Config{RecordSize: QuoteSize,
		FileSize: 8 * QuoteSize, BatchSize: 4 * QuoteSize, BatchTimeout: time.Hour})
	defer freeFunc()
	require.NoError(t, err)
	batch, batchFunc, err := database.NewBatch()
	defer batchFunc()
	require.NoError(t, err)
	for _, key := range []uint64{1, 2, 3} {
		require.NoError(t, database.WriteBatch(batch, MakeSlice(makeQuotes(key))))
	}
	require.Zero(t, countRecords(t, database))
	count, err := database.ReadBatch(batch, 0, MakeSlice(make([]testTick, 10)))
	require.NoError(t, err)
	require.Equal(t, 3, count)
	require.NoError(t, database.WriteBatch(batch, MakeSlice(makeQuotes(4, 5, 6))))
	require.Equal(t, 3, countRecords(t, database))
	require.NoError(t, database.WriteBatch(batch, MakeSlice(makeQuotes(7, 8))))
	require.Equal(t, 8, countRecords(t, database))
	require.NoError(t, database.WriteBatch(batch, MakeSlice(makeQuotes(9))))
	require.NoError(t, database.WriteBatch(batch, MakeSlice(makeQuotes(5))))
	require.Equal(t, 9, countRecords(t, database))
	require.NoError(t, database.WriteBatch(batch, MakeSlice(makeQuotes(10))))
	require.NoError(t, database.WriteBatch(batch, MakeSlice(makeQuotes(11, 12, 13, 14))))
	require.Equal(t, 14, countRecords(t, database))
	require.Error(t, database.WriteBatch(batch, MakeSlice(makeQuotes(16, 15))))
	require.Error(t, database.WriteBatch(batch, MakeSlice(makeQuotes(0))))
	require.Error(t, database.WriteBatch(batch, MakeSlice(make([]uint64, 1))))
	require.NoError(t, database.WriteBatch(batch, MakeSlice[testTick](nil)))
	require.NoError(t, database.WriteBatch(batch, MakeSlice(makeQuotes(20))))
	batch.Free()
	batch.Free()
	require.Equal(t, 15, countRecords(t, database))
	require.Error(t, database.WriteBatch(batch, MakeSlice(makeQuotes(21))))
	require.Error(t, batch.Flush())
	_, err = database.ReadBatch(batch, 0, MakeSlice(make([]testTick, 1)))
	require.Error(t, err)
	require.Equal(t, []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 20},
		quoteKeys(readAll(t, database)))
	{
		counted, countedFunc, err := database.NewBatch()
		defer countedFunc()
		require.NoError(t, err)
		internalOf(database).config.BatchCount = 2
		require.NoError(t, database.WriteBatch(counted, MakeSlice(makeQuotes(30))))
		require.Equal(t, 16, countRecords(t, database))
		require.NoError(t, database.WriteBatch(counted, MakeSlice(makeQuotes(31))))
		require.Equal(t, 16, countRecords(t, database))
		require.NoError(t, database.WriteBatch(counted, MakeSlice(makeQuotes(32))))
		require.Equal(t, 18, countRecords(t, database))
		_, err = database.ReadBatch(counted, 0, MakeSlice(make([]uint64, 1)))
		require.Error(t, err)
	}
	freeFunc()
	reopened, freeFunc, err := New(path, ModeReadWrite,
		Config{RecordSize: QuoteSize, BatchTimeout: 20 * time.Millisecond})
	defer freeFunc()
	require.NoError(t, err)
	require.Equal(t, 20*time.Millisecond, internalOf(reopened).config.BatchTimeout)
	require.Equal(t, 4*QuoteSize, reopened.Config().BatchSize)
	timed, timedFunc, err := reopened.NewBatch()
	defer timedFunc()
	require.NoError(t, err)
	require.NoError(t, reopened.WriteBatch(timed, MakeSlice(makeQuotes(40))))
	require.Eventually(t, func() bool { return countRecords(t, reopened) == 19 }, 5*time.Second,
		5*time.Millisecond)
	freeFunc()
	reader, freeFunc, err := New(path, ModeReadOnly, Config{RecordSize: QuoteSize})
	defer freeFunc()
	require.NoError(t, err)
	require.Equal(t, time.Hour, reader.Config().BatchTimeout)
	_, readerFunc, err := reader.NewBatch()
	defer readerFunc()
	require.Error(t, err)
}

func TestBenchmark_Cancel(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := Benchmark(ctx, t.TempDir(), BenchmarkOptions{Config: Config{RecordSize: QuoteSize},
		DataSize: 1 << 20, FileSizes: []int{256 << 10}}, nil)
	require.ErrorIs(t, err, context.Canceled)
	_, err = Benchmark(context.Background(), t.TempDir(), BenchmarkOptions{}, nil)
	require.Error(t, err)
	_, err = Benchmark(context.Background(), t.TempDir(),
		BenchmarkOptions{Config: Config{RecordSize: QuoteSize, Compression: "lz4"}}, nil)
	require.Error(t, err)
	{
		path := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(path, BenchmarkPrefix+"old", "4096"), 0o755))
		_, err = Benchmark(context.Background(), path,
			BenchmarkOptions{Config: Config{RecordSize: QuoteSize, Compression: "lz4"}}, nil)
		require.Error(t, err)
		_, err = Benchmark(ctx, path, BenchmarkOptions{Config: Config{RecordSize: QuoteSize}}, nil)
		require.Error(t, err)
		entries, err := os.ReadDir(path)
		require.NoError(t, err)
		require.Empty(t, entries)
	}
	_, err = Benchmark(context.Background(), filepath.Join(t.TempDir(), "missing"),
		BenchmarkOptions{Config: Config{RecordSize: QuoteSize}}, nil)
	require.Error(t, err)
}

func TestBenchmark_Search(t *testing.T) {
	t.Parallel()
	for _, compression := range []string{CompressionNone, CompressionS2} {
		path := t.TempDir()
		var steps []BenchmarkStep
		result, err := Benchmark(context.Background(), path, BenchmarkOptions{
			Config:   Config{RecordSize: QuoteSize, Compression: compression},
			DataSize: 4 << 20, FileSizes: []int{256 << 10, 512 << 10}, MaxPrefetch: 4, Passes: 1},
			func(step BenchmarkStep) { steps = append(steps, step) })
		require.NoError(t, err)
		require.Contains(t, []int{256 << 10, 512 << 10}, result.FileSize)
		require.Equal(t, compression, result.Compression)
		require.Equal(t, QuoteSize, result.RecordSize)
		require.LessOrEqual(t, result.Prefetch, 4)
		if result.Prefetch > 0 {
			require.Equal(t, 2*result.Prefetch, result.CacheFiles)
		}
		require.Equal(t, BenchmarkPhaseFill, steps[0].Phase)
		require.Equal(t, 256<<10, steps[0].FileSize)
		if compression == CompressionNone {
			require.Equal(t, 1.0, steps[0].Ratio)
		} else {
			require.Greater(t, steps[0].Ratio, 1.0)
		}
		best := BenchmarkStep{}
		for _, step := range steps[1:] {
			if step.Phase == BenchmarkPhaseMeasure {
				require.Greater(t, step.Throughput, 0.0)
				require.Greater(t, step.Records, 0.0)
				require.Len(t, step.Passes, 1)
				require.Equal(t, step.Passes[0], step.Throughput)
				require.Greater(t, step.Elapsed, 0.0)
				require.Equal(t, max(2*step.Prefetch, 2), step.CacheFiles)
				if step.Best {
					best = step
				}
			}
		}
		require.Equal(t, best.FileSize, result.FileSize)
		require.Equal(t, best.Prefetch, result.Prefetch)
		entries, err := os.ReadDir(path)
		require.NoError(t, err)
		require.Empty(t, entries)
	}
	require.Equal(t, []int{512 << 10, 1 << 20, 2 << 20, 4 << 20, 8 << 20}, BenchmarkFileSizes())
	{
		count := 0
		_, err := Benchmark(context.Background(), t.TempDir(), BenchmarkOptions{
			Config:   Config{RecordSize: QuoteSize},
			DataSize: 1 << 20, FileSizes: []int{256 << 10}, MaxPrefetch: 3, Passes: 1, Extra: 100},
			func(step BenchmarkStep) { count++ })
		require.NoError(t, err)
		require.Equal(t, 5, count)
	}
	require.Equal(t, 0.0, median(nil))
	require.Equal(t, 2.0, median([]float64{3, 1, 2}))
	require.Equal(t, 2.5, median([]float64{4, 1, 2, 3}))
	{
		record := make([]byte, QuoteSize)
		defaultGenerate(41, record)
		require.Equal(t, uint64(42), binary.NativeEndian.Uint64(record))
	}
}

func TestCheck_Errors(t *testing.T) {
	t.Parallel()
	instance, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: QuoteSize,
		FileSize: 4 * QuoteSize, Compression: CompressionNone})
	defer freeFunc()
	require.NoError(t, err)
	require.NoError(t, instance.Write(MakeSlice(makeQuotes(1, 2, 3, 4, 5, 6))))
	engine := instance.(*database)
	require.NoError(t, engine.Check())
	{
		records := engine.records(&engine.files[0])
		binary.NativeEndian.PutUint64(records[QuoteSize:], 9)
		require.Error(t, engine.Check())
		binary.NativeEndian.PutUint64(records[QuoteSize:], 2)
	}
	{
		engine.files[0].offset, engine.files[0].count = HeaderSize+QuoteSize, 3
		require.Error(t, engine.Check())
		engine.files[0].offset, engine.files[0].count = HeaderSize, 4
	}
	{
		binary.NativeEndian.PutUint64(engine.files[0].data, 0)
		require.Error(t, engine.Check())
		binary.NativeEndian.PutUint64(engine.files[0].data, HeaderMagic)
	}
	{
		engine.files[0].count = 3
		require.Error(t, engine.Check())
		engine.files[0].count = -1
		require.Error(t, engine.Check())
		engine.files[0].count = 5
		require.Error(t, engine.Check())
		engine.files[0].count = 4
	}
	{
		engine.files[0].name = 2
		require.Error(t, engine.Check())
		engine.files[0].name = 1
	}
	{
		engine.files[1].name = 0
		require.Error(t, engine.Check())
		engine.files[1].name = 5
	}
	{
		engine.files[0], engine.files[1] = engine.files[1], engine.files[0]
		require.Error(t, engine.Check())
		engine.files[0], engine.files[1] = engine.files[1], engine.files[0]
	}
	{
		records := engine.records(&engine.files[1])
		binary.NativeEndian.PutUint64(engine.files[1].data[HeaderSize+2*QuoteSize:], 99)
		require.Error(t, engine.Check())
		binary.NativeEndian.PutUint64(engine.files[1].data[HeaderSize+2*QuoteSize:], 0)
		require.Len(t, records, 2*QuoteSize)
	}
	require.NoError(t, engine.Check())
}

func TestCompact_Groups(t *testing.T) {
	t.Parallel()
	path := t.TempDir()
	database, freeFunc, err := New(path, modeNew, Config{RecordSize: QuoteSize,
		FileSize: 8 * QuoteSize})
	defer freeFunc()
	require.NoError(t, err)
	require.NoError(t, database.Write(MakeSlice(makeQuotes(10, 20, 30, 40, 50, 60, 70, 80))))
	require.NoError(t, database.Write(MakeSlice(makeQuotes(15, 35, 55, 75))))
	require.Equal(t, []uint64{10, 15, 20, 30, 35, 40, 50, 55, 60, 70, 75, 80},
		quoteKeys(readAll(t, database)))
	require.Equal(t, []string{makeFileName(10), makeFileName(60)}, dataNames(t, path))
	require.NoError(t, database.Write(MakeSlice(makeQuotes(90))))
	require.NoError(t, database.Write(MakeSlice(makeQuotes(25))))
	require.Equal(t, []string{makeFileName(10), makeFileName(55), makeFileName(60)},
		dataNames(t, path))
	require.NoError(t, database.Compact())
	require.Equal(t, []string{makeFileName(10), makeFileName(55)}, dataNames(t, path))
	require.Equal(t, []uint64{10, 15, 20, 25, 30, 35, 40, 50, 55, 60, 70, 75, 80, 90},
		quoteKeys(readAll(t, database)))
	require.NoError(t, database.Write(MakeSlice(makeQuotes(100))))
	require.NoError(t, database.Compact())
	require.Equal(t, []string{makeFileName(10), makeFileName(55)}, dataNames(t, path))
	require.Equal(t, 15, countRecords(t, database))
	freeFunc()
	reopened, freeFunc, err := New(path, ModeReadWrite, Config{RecordSize: QuoteSize})
	defer freeFunc()
	require.NoError(t, err)
	require.Equal(t, []uint64{10, 15, 20, 25, 30, 35, 40, 50, 55, 60, 70, 75, 80, 90, 100},
		quoteKeys(readAll(t, reopened)))
	freeFunc()
	reader, freeFunc, err := New(path, ModeReadOnly, Config{RecordSize: QuoteSize})
	defer freeFunc()
	require.NoError(t, err)
	require.Error(t, reader.Compact())
	require.Equal(t, 15, len(readAll(t, reader)))
}

func TestCompactor_Idle(t *testing.T) {
	t.Parallel()
	path := t.TempDir()
	engine := &database{}
	require.NoError(t, engine.internalNew(path, modeNew, Config{RecordSize: QuoteSize,
		FileSize: 4 * QuoteSize}))
	defer engine.Free()
	engine.startCompactor(50 * time.Millisecond)
	for _, key := range []uint64{1, 10, 20, 30, 40, 50} {
		require.NoError(t, engine.Write(MakeSlice(makeQuotes(key))))
	}
	require.NoError(t, engine.Write(MakeSlice(makeQuotes(5, 25, 45))))
	require.Eventually(t, func() bool {
		return len(dataNames(t, path)) == 3
	}, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, []uint64{1, 5, 10, 20, 25, 30, 40, 45, 50}, quoteKeys(readAll(t, engine)))
	engine.Free()
	engine.Free()
}

func TestCompression_Modes(t *testing.T) {
	t.Parallel()
	path := t.TempDir()
	packed := Config{RecordSize: QuoteSize, FileSize: 64 * QuoteSize,
		Compression: CompressionZstd, CacheFiles: 1, CompressionDelay: 10 * time.Millisecond}
	database, freeFunc, err := New(path, modeNew, packed)
	defer freeFunc()
	require.NoError(t, err)
	keys := make([]uint64, 1000)
	for index := range keys {
		keys[index] = uint64(1000 + 3*index)
	}
	require.NoError(t, database.Write(MakeSlice(makeQuotes(keys...))))
	require.NoError(t, database.Write(MakeSlice(makeQuotes(1, 1001, 1002, 5000))))
	keys = append([]uint64{1}, keys...)
	keys = slices.Insert(keys, 2, 1001, 1002)
	keys = append(keys, 5000)
	require.Equal(t, keys, quoteKeys(readAll(t, database)))
	require.NoError(t, database.Sync())
	magic := func(name string) (uint64, int64) {
		data, err := os.ReadFile(filepath.Join(path, name))
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(data), KeySize)
		return binary.NativeEndian.Uint64(data), int64(len(data))
	}
	names := dataNames(t, path)
	require.Greater(t, len(names), 10)
	for _, name := range names {
		value, size := magic(name)
		require.Equal(t, PackedMagic, value)
		require.Less(t, size, int64(HeaderSize+64*QuoteSize))
	}
	require.NoError(t, database.Write(MakeSlice(makeQuotes(6000))))
	keys = append(keys, 6000)
	require.Eventually(t, func() bool {
		engine := internalOf(database)
		engine.locker.RLock()
		defer engine.locker.RUnlock()
		return !slices.ContainsFunc(engine.files, func(file dataFile) bool { return file.dirty })
	}, 5*time.Second, 5*time.Millisecond)
	freeFunc()
	{
		reader, freeFunc, err := New(path, ModeReadOnly, Config{RecordSize: QuoteSize,
			Compression: CompressionNone})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, keys, quoteKeys(readAll(t, reader)))
		value, _ := magic(names[0])
		require.Equal(t, PackedMagic, value)
		freeFunc()
	}
	{
		raw, freeFunc, err := New(path, ModeReadWrite, Config{RecordSize: QuoteSize,
			Compression: CompressionNone})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, keys, quoteKeys(readAll(t, raw)))
		for _, name := range dataNames(t, path) {
			value, _ := magic(name)
			require.Equal(t, PackedMagic, value)
		}
		extra := make([]uint64, 100)
		for index := range extra {
			extra[index] = uint64(7000 + index)
		}
		require.NoError(t, raw.Write(MakeSlice(makeQuotes(extra...))))
		keys = append(keys, extra...)
		require.NoError(t, raw.Sync())
		require.Equal(t, keys, quoteKeys(readAll(t, raw)))
		counts := map[uint64]int{}
		for _, name := range dataNames(t, path) {
			value, size := magic(name)
			if counts[value]++; value == HeaderMagic {
				require.Equal(t, int64(HeaderSize+64*QuoteSize), size)
			}
		}
		require.NotZero(t, counts[HeaderMagic])
		require.NotZero(t, counts[PackedMagic])
		freeFunc()
	}
	{
		reader, freeFunc, err := New(path, ModeReadOnly, packed)
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, keys, quoteKeys(readAll(t, reader)))
		freeFunc()
	}
	{
		repacked, freeFunc, err := New(path, ModeReadWrite, packed)
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, CompressionZstd, repacked.Config().Compression)
		require.Equal(t, keys, quoteKeys(readAll(t, repacked)))
		require.NoError(t, repacked.Compact())
		require.Equal(t, keys, quoteKeys(readAll(t, repacked)))
		freeFunc()
	}
	for _, name := range dataNames(t, path) {
		value, _ := magic(name)
		require.Contains(t, []uint64{PackedMagic, HeaderMagic}, value)
	}
	{
		_, freeFunc, err := New(path, ModeReadWrite, Config{RecordSize: QuoteSize, Compression: "lz4"})
		defer freeFunc()
		require.Error(t, err)
		_, freeFunc, err = New(path, ModeReadWrite, Config{RecordSize: QuoteSize,
			CompressionLevel: "turbo"})
		defer freeFunc()
		require.Error(t, err)
		_, freeFunc, err = New(t.TempDir(), modeNew, Config{RecordSize: QuoteSize, Compression: "lz4"})
		defer freeFunc()
		require.Error(t, err)
	}
	for _, level := range []string{LevelDefault, LevelBetter, LevelBest} {
		_, err := encoderLevel(level)
		require.NoError(t, err)
	}
	_, err = encoderLevel("turbo")
	require.ErrorContains(t, err, "unsupported compression level")
	{
		name := filepath.Join(path, dataNames(t, path)[0])
		data, err := os.ReadFile(name)
		require.NoError(t, err)
		corrupted := slices.Clone(data)
		binary.NativeEndian.PutUint64(corrupted[KeySize:], 1)
		require.NoError(t, os.WriteFile(name, corrupted, 0o644))
		reader, freeFunc, err := New(path, ModeReadOnly, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.NoError(t, err)
		_, err = reader.Read(0, MakeSlice(make([]testTick, 10)))
		require.Error(t, err)
		freeFunc()
		corrupted = slices.Clone(data)
		corrupted[len(corrupted)-1] ^= 0xff
		require.NoError(t, os.WriteFile(name, corrupted, 0o644))
		reader, freeFunc, err = New(path, ModeReadOnly, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.NoError(t, err)
		_, err = reader.Read(0, MakeSlice(make([]testTick, 10)))
		require.Error(t, err)
		require.Error(t, reader.Check())
		require.NoError(t, os.WriteFile(name, data[:HeaderSize-1], 0o644))
		freeFunc()
		reader, freeFunc, err = New(path, ModeReadOnly, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.NoError(t, err)
		require.NoError(t, reader.Check())
		require.Less(t, countRecords(t, reader), len(keys))
	}
}

func TestCompression_Misa77(t *testing.T) {
	t.Parallel()
	if !misa77.Available {
		_, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: QuoteSize,
			Compression: CompressionMisa77EC})
		defer freeFunc()
		require.ErrorContains(t, err, "needs cgo")
		require.Equal(t, CompressionS2, DefaultCompression())
		return
	}
	require.Equal(t, CompressionMisa77EC, DefaultCompression())
	require.Equal(t, LevelBest, DefaultLevel(CompressionDefault))
	require.Equal(t, LevelBest, DefaultLevel(CompressionMisa77))
	require.Equal(t, LevelFastest, DefaultLevel(CompressionZstd))
	require.Equal(t, []int{1, 3, 5, 6, 6}, []int{misa77Level(CompressionMisa77, LevelFastest),
		misa77Level(CompressionMisa77, LevelDefault), misa77Level(CompressionMisa77, LevelBetter),
		misa77Level(CompressionMisa77, LevelBest), misa77Level(CompressionMisa77, "")})
	require.Equal(t, []int{11, 12, 13, 13}, []int{misa77Level(CompressionMisa77EC, LevelFastest),
		misa77Level(CompressionMisa77EC, LevelBetter), misa77Level(CompressionMisa77EC, LevelBest),
		misa77Level(CompressionMisa77EC, "")})
	path := t.TempDir()
	magics := func() map[uint64]int {
		result := map[uint64]int{}
		for _, name := range dataNames(t, path) {
			data, err := os.ReadFile(filepath.Join(path, name))
			require.NoError(t, err)
			result[binary.NativeEndian.Uint64(data)]++
		}
		return result
	}
	walk, ticks := makeTickWalk(), make([]testTick, 3000)
	for index := range ticks {
		ticks[index] = walk.next()
	}
	{
		database, freeFunc, err := New(path, modeNew, Config{RecordSize: QuoteSize,
			FileSize: 500 * QuoteSize, Filter: FilterKeyColumn, CacheFiles: 2})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, CompressionMisa77EC, database.Config().Compression)
		require.Equal(t, LevelBest, database.Config().CompressionLevel)
		require.NoError(t, database.Write(MakeSlice(ticks[:2000])))
		require.NoError(t, database.Sync())
		require.Equal(t, map[uint64]int{Misa77Magic: len(dataNames(t, path))}, magics())
		require.Equal(t, ticks[:2000], readAll(t, database))
		freeFunc()
	}
	{
		database, freeFunc, err := New(path, ModeReadWrite, Config{Compression: CompressionS2})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, LevelBest, database.Config().CompressionLevel)
		require.NoError(t, database.Write(MakeSlice(ticks[2000:])))
		require.NoError(t, database.Sync())
		require.Len(t, magics(), 2)
		require.Equal(t, ticks, readAll(t, database))
		freeFunc()
	}
	{
		database, freeFunc, err := New(path, ModeReadOnly, Config{CacheFiles: 8, Prefetch: 3})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, ticks, readAll(t, database))
		require.NoError(t, database.Check())
		freeFunc()
	}
	{
		name := ""
		for _, entry := range dataNames(t, path) {
			data, err := os.ReadFile(filepath.Join(path, entry))
			require.NoError(t, err)
			if binary.NativeEndian.Uint64(data) == Misa77Magic {
				name = filepath.Join(path, entry)
			}
		}
		require.NotEmpty(t, name)
		data, err := os.ReadFile(name)
		require.NoError(t, err)
		broken := slices.Clone(data)
		for index := HeaderSize + 16; index < len(broken); index += 5 {
			broken[index] ^= 0x5a
		}
		require.NoError(t, os.WriteFile(name, broken, 0o644))
		reader, freeFunc, err := New(path, ModeReadOnly, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.NoError(t, err)
		require.Error(t, reader.Check())
		freeFunc()
		require.NoError(t, os.WriteFile(name, data[:HeaderSize+4], 0o644))
		reader, freeFunc, err = New(path, ModeReadOnly, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.NoError(t, err)
		require.ErrorContains(t, reader.Check(), "too short")
		freeFunc()
	}
}

func TestCompression_S2(t *testing.T) {
	t.Parallel()
	path := t.TempDir()
	config := Config{RecordSize: QuoteSize, FileSize: 64 * QuoteSize, Compression: CompressionS2,
		CacheFiles: 2}
	magics := func() map[uint64]int {
		result := map[uint64]int{}
		for _, name := range dataNames(t, path) {
			data, err := os.ReadFile(filepath.Join(path, name))
			require.NoError(t, err)
			result[binary.NativeEndian.Uint64(data)]++
		}
		return result
	}
	keys := make([]uint64, 500)
	for index := range keys {
		keys[index] = uint64(10 + 2*index)
	}
	for _, level := range []string{LevelFastest, LevelBetter, LevelBest} {
		config.CompressionLevel = level
		database, freeFunc, err := New(path, ModeReadWrite|ModeCreate|ModeTruncate, config)
		defer freeFunc()
		require.NoError(t, err)
		require.NoError(t, database.Write(MakeSlice(makeQuotes(keys...))))
		require.NoError(t, database.Sync())
		require.Equal(t, map[uint64]int{S2Magic: len(dataNames(t, path))}, magics())
		require.Equal(t, keys, quoteKeys(readAll(t, database)))
		freeFunc()
	}
	{
		database, freeFunc, err := New(path, ModeReadWrite,
			Config{RecordSize: QuoteSize, Compression: CompressionZstd})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, keys, quoteKeys(readAll(t, database)))
		require.NoError(t, database.Write(MakeSlice(makeQuotes(11, 2000))))
		require.NoError(t, database.Sync())
		require.Len(t, magics(), 2)
		freeFunc()
	}
	keys = slices.Insert(keys, 1, 11)
	keys = append(keys, 2000)
	{
		reader, freeFunc, err := New(path, ModeReadOnly, Config{})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, keys, quoteKeys(readAll(t, reader)))
		freeFunc()
	}
	{
		name := ""
		for _, entry := range dataNames(t, path) {
			data, err := os.ReadFile(filepath.Join(path, entry))
			require.NoError(t, err)
			if binary.NativeEndian.Uint64(data) == S2Magic {
				name = filepath.Join(path, entry)
			}
		}
		require.NotEmpty(t, name)
		data, err := os.ReadFile(name)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(name, append(slices.Clone(data[:HeaderSize]), 0xff),
			0o644))
		reader, freeFunc, err := New(path, ModeReadOnly, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.NoError(t, err)
		require.Error(t, reader.Check())
		freeFunc()
	}
}

func TestDatabase_Concurrent(t *testing.T) {
	t.Parallel()
	database, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: QuoteSize,
		FileSize: 4 * QuoteSize})
	defer freeFunc()
	require.NoError(t, err)
	var group sync.WaitGroup
	for index := range 50 {
		group.Go(func() {
			target := make([]testTick, 3)
			_, err := database.Read(0, MakeSlice(target))
			require.NoError(t, err)
			_, err = database.Read(0, MakeSlice(make([]testTick, 1)))
			require.NoError(t, err)
			require.LessOrEqual(t, countRecords(t, database), 100)
		})
		require.NoError(t, database.Write(MakeSlice(makeQuotes(uint64(2*index+1)))))
		require.NoError(t, database.Write(MakeSlice(makeQuotes(uint64(2*index+2)))))
	}
	group.Wait()
	require.Equal(t, 100, countRecords(t, database))
}

func TestFilter_Allocations(t *testing.T) {
	walk, ticks, loads := makeTickWalk(), make([]testTick, 2000), 20
	for index := range ticks {
		ticks[index] = walk.next()
	}
	for _, compression := range []string{CompressionS2, CompressionZstd} {
		allocations := map[int]float64{}
		for _, filter := range Filters() {
			database, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: QuoteSize,
				FileSize: 64 * QuoteSize, Type: "ticks", Filter: filter,
				Compression: compression, CacheFiles: 1})
			defer freeFunc()
			require.NoError(t, err)
			require.NoError(t, database.Write(MakeSlice(ticks)))
			require.NoError(t, database.Sync())
			target := make([]testTick, 10)
			allocations[filter] = testing.AllocsPerRun(20, func() {
				for index := range loads {
					tick := ticks[index*len(ticks)/loads]
					count, err := database.Read(tick.Time.Microsecond(), MakeSlice(target))
					if err != nil || count != len(target) || target[0] != tick {
						panic("unexpected read result")
					}
				}
			})
			freeFunc()
		}
		// NOTE: Loading a packed file allocates to open it; a filter must add nothing per load,
		// the delta leaves room for the noise of the race detector.
		require.InDelta(t, allocations[FilterNone], allocations[FilterColumns], float64(loads/2),
			compression)
		require.InDelta(t, allocations[FilterNone], allocations[FilterKeyColumn],
			float64(loads/2), compression)
	}
}

func TestFilter_Database(t *testing.T) {
	t.Parallel()
	walk, ticks := makeTickWalk(), make([]testTick, 20000)
	for index := range ticks {
		ticks[index] = walk.next()
	}
	for _, compression := range availableCodecs(CompressionZstd, CompressionS2, CompressionMisa77,
		CompressionMisa77EC, CompressionNone) {
		sizes := map[int]int64{}
		for _, filter := range Filters() {
			path := t.TempDir()
			database, freeFunc, err := New(path, modeNew, Config{RecordSize: QuoteSize,
				FileSize: 1000 * QuoteSize, Type: "ticks", Filter: filter,
				Compression: compression, CacheFiles: 2})
			defer freeFunc()
			require.NoError(t, err)
			require.NoError(t, database.Write(MakeSlice(ticks)))
			freeFunc()
			for _, name := range dataNames(t, path) {
				data, err := os.ReadFile(filepath.Join(path, name))
				require.NoError(t, err)
				require.GreaterOrEqual(t, len(data), HeaderSize)
				if compression == CompressionNone {
					require.Zero(t, binary.NativeEndian.Uint64(data[FilterOffset:]))
				} else {
					require.Equal(t, uint64(filter), binary.NativeEndian.Uint64(data[FilterOffset:]))
				}
				require.Equal(t, "ticks", typeName(data[TypeOffset:HeaderSize]))
			}
			database, freeFunc, err = New(path, ModeReadOnly, Config{Type: "ticks",
				Filter: filter, CacheFiles: 8, Prefetch: 3})
			defer freeFunc()
			require.NoError(t, err)
			require.Equal(t, "ticks", database.Config().Type)
			require.Equal(t, filter, database.Config().Filter)
			require.Equal(t, ticks, readAll(t, database))
			status, err := database.Status()
			require.NoError(t, err)
			sizes[filter] = status.FileSize
			freeFunc()
		}
		if compression == CompressionNone {
			require.Equal(t, sizes[FilterNone], sizes[FilterColumns])
		} else {
			require.Less(t, sizes[FilterColumns], sizes[FilterNone])
			require.Less(t, sizes[FilterKeyColumn], sizes[FilterNone])
		}
	}
}

func TestFilter_Errors(t *testing.T) {
	t.Parallel()
	config := Config{RecordSize: QuoteSize, FileSize: 64 * QuoteSize, Type: "ticks",
		Filter: FilterKeyColumn, Compression: CompressionS2}
	{
		_, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: QuoteSize, Filter: 9})
		defer freeFunc()
		require.ErrorContains(t, err, "failed to check filter")
		require.ErrorContains(t, err, "unsupported filter (9)")
	}
	{
		_, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: 12,
			Filter: FilterColumns})
		defer freeFunc()
		require.ErrorContains(t, err, "filter (1) needs records of 8-byte fields")
	}
	{
		_, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: QuoteSize,
			Type: "seventeen-letters"})
		defer freeFunc()
		require.ErrorContains(t, err, "failed to check data type")
		require.ErrorContains(t, err, "is longer than 16 bytes")
	}
	{
		_, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: QuoteSize,
			Type: "ti\x00cks"})
		defer freeFunc()
		require.ErrorContains(t, err, "has a zero byte")
	}
	path := t.TempDir()
	database, freeFunc, err := New(path, modeNew, config)
	defer freeFunc()
	require.NoError(t, err)
	require.NoError(t, database.Write(MakeSlice(makeQuotes(1, 2, 3))))
	freeFunc()
	{
		_, freeFunc, err := New(path, ModeReadOnly, Config{Type: "candles"})
		defer freeFunc()
		require.ErrorContains(t, err, "config does not match")
	}
	{
		_, freeFunc, err := New(path, ModeReadOnly, Config{Filter: FilterColumns})
		defer freeFunc()
		require.ErrorContains(t, err, "config does not match")
	}
	name := filepath.Join(path, dataNames(t, path)[0])
	data, err := os.ReadFile(name)
	require.NoError(t, err)
	{
		broken := slices.Clone(data)
		binary.NativeEndian.PutUint64(broken[FilterOffset:], 7)
		require.NoError(t, os.WriteFile(name, broken, 0o644))
		database, freeFunc, err := New(path, ModeReadOnly, Config{})
		defer freeFunc()
		require.NoError(t, err)
		_, err = database.Read(0, MakeSlice(make([]testTick, 3)))
		require.ErrorContains(t, err, "failed to check filter of data file")
		require.ErrorContains(t, err, "unsupported filter (7)")
		freeFunc()
	}
	{
		broken := slices.Clone(data)
		copy(broken[TypeOffset:HeaderSize], "candles\x00\x00")
		require.NoError(t, os.WriteFile(name, broken, 0o644))
		database, freeFunc, err := New(path, ModeReadOnly, Config{})
		defer freeFunc()
		require.NoError(t, err)
		_, err = database.Read(0, MakeSlice(make([]testTick, 3)))
		require.ErrorContains(t, err, "has data type 'candles', expected 'ticks'")
		freeFunc()
	}
	require.NoError(t, os.WriteFile(name, data, 0o644))
	configPath := filepath.Join(path, ConfigName)
	text, err := os.ReadFile(configPath)
	require.NoError(t, err)
	require.Contains(t, string(text), "filter = 2")
	require.Contains(t, string(text), "type = \"ticks\"")
	require.NoError(t, os.WriteFile(configPath, []byte(strings.Replace(string(text),
		"filter = 2", "filter = 7", 1)), 0o644))
	{
		_, freeFunc, err := New(path, ModeReadOnly, Config{})
		defer freeFunc()
		require.ErrorContains(t, err, "failed to check filter of config")
	}
}

func TestFilter_Layout(t *testing.T) {
	t.Parallel()
	records := []uint64{10, 100, 1000, 12, 105, 990, 15, 103, 1000}
	minus := func(value uint64) uint64 {
		return -value
	}
	{
		target := make([]uint64, len(records))
		encodeFilter(FilterColumns, 3, MakeSlice(records).Data(), MakeSlice(target).Data())
		require.Equal(t, []uint64{10, 2, 3, 100, 5, minus(2), 1000, minus(10), 10}, target)
	}
	{
		target := make([]uint64, len(records))
		encodeFilter(FilterKeyColumn, 3, MakeSlice(records).Data(), MakeSlice(target).Data())
		require.Equal(t, []uint64{10, 2, 3, 100, 1000, 5, minus(10), minus(2), 10}, target)
	}
	walk := makeTickWalk()
	for _, filter := range Filters()[1:] {
		for fields := 1; fields <= 12; fields++ {
			for _, count := range []int{0, 1, 2, 7, 100} {
				source := make([]uint64, fields*count)
				for index := range source {
					source[index] = walk.random() >> (walk.random() % 64)
				}
				encoded, decoded := make([]uint64, len(source)), make([]uint64, len(source))
				std, back := make([]uint64, len(source)), make([]uint64, len(source))
				encodeFilter(filter, fields, MakeSlice(source).Data(), MakeSlice(encoded).Data())
				decodeFilter(filter, fields, MakeSlice(encoded).Data(), MakeSlice(decoded).Data())
				require.Equal(t, source, decoded)
				encodeFilterGo(filter, fields, MakeSlice(source).Data(), MakeSlice(std).Data())
				decodeFilterGo(filter, fields, MakeSlice(std).Data(), MakeSlice(back).Data())
				require.Equal(t, std, encoded)
				require.Equal(t, source, back)
			}
		}
	}
}

func TestJournal_Crash(t *testing.T) {
	t.Parallel()
	for _, compression := range []string{CompressionNone, CompressionZstd, CompressionS2} {
		path := t.TempDir()
		config := Config{RecordSize: QuoteSize, FileSize: 64 * QuoteSize,
			Compression: compression, CacheFiles: 2, CompressionDelay: time.Hour,
			Journal: JournalSync}
		database, freeFunc, err := New(path, modeNew, config)
		defer freeFunc()
		require.NoError(t, err)
		model := map[uint64]testTick{}
		write := func(keys ...uint64) {
			quotes := makeQuotes(keys...)
			for index := range quotes {
				quotes[index].Price.Bid = testDouble(len(model))
				model[keys[index]] = quotes[index]
			}
			require.NoError(t, database.Write(MakeSlice(quotes)))
		}
		expected := func() []testTick {
			keys := slices.Sorted(maps.Keys(model))
			result := make([]testTick, len(keys))
			for index, key := range keys {
				result[index] = model[key]
			}
			return result
		}
		keys := make([]uint64, 300)
		for index := range keys {
			keys[index] = uint64(100 + 4*index)
		}
		write(keys...)
		require.NoError(t, database.Sync())
		journal := filepath.Join(path, JournalName)
		info, err := os.Stat(journal)
		require.NoError(t, err)
		require.Equal(t, int64(JournalHeaderSize), info.Size())
		write(102, 106, 110, 300, 301, 302)
		write(1, 2, 3)
		write(104, 108)
		for index := range keys {
			keys[index] = uint64(2000 + index)
		}
		write(keys...)
		info, err = os.Stat(journal)
		require.NoError(t, err)
		require.NotZero(t, info.Size())
		crashDatabase(internalOf(database))
		{
			_, freeFunc, err := New(path, ModeReadOnly, Config{RecordSize: QuoteSize})
			defer freeFunc()
			require.Error(t, err)
		}
		if compression == CompressionNone {
			names := dataNames(t, path)
			name := filepath.Join(path, names[len(names)-1])
			data, err := os.ReadFile(name)
			require.NoError(t, err)
			clear(data[HeaderSize+10*QuoteSize : HeaderSize+20*QuoteSize])
			require.NoError(t, os.WriteFile(name, data, 0o644))
			require.NoError(t, os.Remove(filepath.Join(path, names[len(names)-2])))
		}
		recovered, freeFunc, err := New(path, ModeReadWrite, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, JournalSync, recovered.Config().Journal)
		require.Equal(t, expected(), readAll(t, recovered))
		info, err = os.Stat(journal)
		require.NoError(t, err)
		require.Equal(t, int64(JournalHeaderSize), info.Size())
		database = recovered
		write(5, 7000)
		require.NoError(t, recovered.Compact())
		require.Equal(t, expected(), readAll(t, recovered))
		freeFunc()
		reader, freeFunc, err := New(path, ModeReadOnly, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, expected(), readAll(t, reader))
		freeFunc()
	}
}

func TestJournal_CrashPacking(t *testing.T) {
	// NOTE: Not parallel: the test hands out the packing slots of the shared pool.
	synctest.Test(t, func(t *testing.T) {
		slots, databases := make(chan *storeSlot, 1), Memory().Databases
		pool.mutex.Lock()
		saved := pool.slots
		pool.slots = slots
		pool.mutex.Unlock()
		defer func() {
			pool.mutex.Lock()
			pool.slots = saved
			pool.mutex.Unlock()
		}()
		path := t.TempDir()
		database, freeFunc, err := New(path, modeNew, Config{RecordSize: QuoteSize,
			FileSize: 4 * QuoteSize, Compression: CompressionS2, CompressionDelay: time.Hour,
			Journal: JournalSync})
		defer freeFunc()
		require.NoError(t, err)
		require.NoError(t, database.Write(MakeSlice(makeQuotes(1, 2, 3, 4, 5))))
		crashed := make(chan struct{})
		go func() {
			crashDatabase(internalOf(database))
			close(crashed)
		}()
		synctest.Wait()
		select {
		case <-crashed:
		default:
			// NOTE: The crash waits for the pack of the full file, which waits for a slot.
			slots <- &storeSlot{}
			<-crashed
		}
		recovered, freeFunc, err := New(path, ModeReadWrite, Config{Compression: CompressionNone})
		defer freeFunc()
		require.NoError(t, err)
		select {
		case slots <- &storeSlot{}:
			// NOTE: A pack left by the crash lands now, over the reopened file.
			synctest.Wait()
		default:
		}
		require.NoError(t, recovered.Check())
		require.Equal(t, []uint64{1, 2, 3, 4, 5}, quoteKeys(readAll(t, recovered)))
		require.Equal(t, databases+1, Memory().Databases)
	})
}

func TestJournal_Foreign(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	config := Config{RecordSize: QuoteSize, FileSize: 4 * QuoteSize, Journal: JournalSync}
	foreign, own := filepath.Join(root, "foreign"), filepath.Join(root, "own")
	database, freeFunc, err := New(foreign, modeNew, config)
	defer freeFunc()
	require.NoError(t, err)
	require.NoError(t, database.Write(MakeSlice(makeQuotes(100, 101))))
	crashDatabase(internalOf(database))
	journal, err := os.ReadFile(filepath.Join(foreign, JournalName))
	require.NoError(t, err)
	require.Greater(t, len(journal), JournalHeaderSize)
	database, freeFunc, err = New(own, modeNew, config)
	defer freeFunc()
	require.NoError(t, err)
	require.NoError(t, database.Write(MakeSlice(makeQuotes(1, 2))))
	freeFunc()
	require.NoError(t, os.WriteFile(filepath.Join(own, JournalName), journal, 0o644))
	{
		logger := &testLogger{}
		reader, freeFunc, err := New(own, ModeReadOnly, Config{Log: logger})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, []uint64{1, 2}, quoteKeys(readAll(t, reader)))
		require.Contains(t, logger.text(), "WARN database '"+own+"': journal belongs to database '"+
			readUUID(t, foreign).String()+"', it is skipped")
		freeFunc()
		kept, err := os.ReadFile(filepath.Join(own, JournalName))
		require.NoError(t, err)
		require.Equal(t, journal, kept)
	}
	{
		logger := &testLogger{}
		writer, freeFunc, err := New(own, ModeReadWrite, Config{Log: logger})
		defer freeFunc()
		require.NoError(t, err)
		require.Contains(t, logger.text(), "it is removed")
		require.NotContains(t, logger.text(), "is replayed")
		require.Equal(t, []uint64{1, 2}, quoteKeys(readAll(t, writer)))
		data, err := os.ReadFile(filepath.Join(own, JournalName))
		require.NoError(t, err)
		uuid := readUUID(t, own)
		require.Equal(t, uuid[:], data[KeySize:JournalHeaderSize])
	}
}

func TestJournal_Modes(t *testing.T) {
	t.Parallel()
	path := t.TempDir()
	config := Config{RecordSize: QuoteSize, FileSize: 16 * QuoteSize, Compression: CompressionZstd,
		CompressionDelay: time.Hour, Journal: JournalSync, JournalSize: 4 * QuoteSize}
	database, freeFunc, err := New(path, modeNew, config)
	defer freeFunc()
	require.NoError(t, err)
	journal := filepath.Join(path, JournalName)
	for key := range uint64(21) {
		require.NoError(t, database.Write(MakeSlice(makeQuotes(2*key+2))))
		info, err := os.Stat(journal)
		require.NoError(t, err)
		require.LessOrEqual(t, info.Size(), int64(4*QuoteSize+2*JournalBlockSize))
	}
	require.NoError(t, database.Write(MakeSlice(makeQuotes(100))))
	data, err := os.ReadFile(journal)
	require.NoError(t, err)
	require.NotEmpty(t, data)
	crashDatabase(internalOf(database))
	{
		torn := append(slices.Clone(data), data[:JournalBlockSize+5]...)
		require.NoError(t, os.WriteFile(journal, torn, 0o644))
		recovered, freeFunc, err := New(path, ModeReadWrite,
			Config{RecordSize: QuoteSize, Journal: JournalNone})
		defer freeFunc()
		require.NoError(t, err)
		require.NoFileExists(t, journal)
		require.Equal(t, JournalNone, recovered.Config().Journal)
		require.Equal(t, 22, countRecords(t, recovered))
		require.NoError(t, recovered.Write(MakeSlice(makeQuotes(5))))
		require.NoFileExists(t, journal)
		freeFunc()
	}
	{
		recovered, freeFunc, err := New(path, ModeReadWrite,
			Config{RecordSize: QuoteSize, Journal: JournalSync})
		defer freeFunc()
		require.NoError(t, err)
		require.NoError(t, recovered.Write(MakeSlice(makeQuotes(1000))))
		crashDatabase(internalOf(recovered))
		data, err := os.ReadFile(journal)
		require.NoError(t, err)
		binary.LittleEndian.PutUint32(data[JournalHeaderSize+8:], 0)
		require.NoError(t, os.WriteFile(journal, data, 0o644))
		reopened, freeFunc, err := New(path, ModeReadWrite|ModeTruncate, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.NoError(t, err)
		require.Zero(t, countRecords(t, reopened))
		require.NoError(t, reopened.Write(MakeSlice(makeQuotes(1))))
		freeFunc()
	}
	{
		_, freeFunc, err := New(path, ModeReadWrite, Config{RecordSize: QuoteSize, Journal: "fast"})
		defer freeFunc()
		require.Error(t, err)
	}
}

func TestJournal_Overlap(t *testing.T) {
	t.Parallel()
	for _, compression := range []string{CompressionNone, CompressionS2} {
		path := t.TempDir()
		config := Config{RecordSize: QuoteSize, FileSize: 4 * QuoteSize, Compression: compression,
			CompressionDelay: time.Hour, Journal: JournalSync}
		database, freeFunc, err := New(path, modeNew, config)
		defer freeFunc()
		require.NoError(t, err)
		require.NoError(t, database.Sync())
		require.NoError(t, database.Write(MakeSlice(makeQuotes(10, 20, 30, 40))))
		require.NoError(t, database.Sync())
		require.NoError(t, database.Write(MakeSlice(makeQuotes(30, 40))))
		crashDatabase(internalOf(database))
		require.NoError(t, os.WriteFile(filepath.Join(path, makeFileName(30)), nil, 0o644))
		recovered, freeFunc, err := New(path, ModeReadWrite, config)
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, []uint64{10, 20, 30, 40}, quoteKeys(readAll(t, recovered)))
		require.Equal(t, []string{makeFileName(10), makeFileName(30)}, dataNames(t, path))
		freeFunc()
	}
}

func TestLevels_Codecs(t *testing.T) {
	t.Parallel()
	require.Equal(t, []string{LevelFastest, LevelBetter, LevelBest}, Levels(CompressionS2))
	require.Equal(t, []string{LevelFastest, LevelDefault, LevelBetter, LevelBest},
		Levels(CompressionZstd))
	require.Equal(t, []string{LevelFastest, LevelDefault, LevelBetter, LevelBest},
		Levels(CompressionMisa77))
	require.Equal(t, []string{LevelFastest, LevelBetter, LevelBest}, Levels(CompressionMisa77EC))
	require.Equal(t, Levels(DefaultCompression()), Levels(CompressionDefault))
	require.Empty(t, Levels(CompressionNone))
	walk, ticks := makeTickWalk(), make([]testTick, 3000)
	for index := range ticks {
		ticks[index] = walk.next()
	}
	for _, compression := range availableCodecs(CompressionS2, CompressionZstd, CompressionMisa77,
		CompressionMisa77EC) {
		sizes := []int64{}
		for _, level := range Levels(compression) {
			path := t.TempDir()
			database, freeFunc, err := New(path, modeNew, Config{RecordSize: QuoteSize,
				FileSize: 1000 * QuoteSize, Compression: compression, CompressionLevel: level})
			defer freeFunc()
			require.NoError(t, err)
			require.NoError(t, database.Write(MakeSlice(ticks)))
			freeFunc()
			database, freeFunc, err = New(path, ModeReadOnly, Config{})
			defer freeFunc()
			require.NoError(t, err)
			require.Equal(t, level, database.Config().CompressionLevel)
			require.Equal(t, ticks, readAll(t, database))
			status, err := database.Status()
			require.NoError(t, err)
			sizes = append(sizes, status.FileSize)
			freeFunc()
		}
		require.Less(t, sizes[len(sizes)-1], sizes[0])
	}
	{
		database, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: QuoteSize,
			Compression: CompressionS2, CompressionLevel: LevelDefault})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, LevelFastest, database.Config().CompressionLevel)
	}
	{
		_, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: QuoteSize,
			Compression: CompressionNone, CompressionLevel: LevelDefault})
		defer freeFunc()
		require.NoError(t, err)
		require.ErrorContains(t, ValidateConfig(Config{Compression: CompressionZstd,
			CompressionLevel: "turbo"}), "unsupported compression level 'turbo' of 'zstd'")
		require.ErrorContains(t, ValidateConfig(Config{Compression: CompressionNone,
			CompressionLevel: "turbo"}), "unsupported compression level")
	}
}

func TestMemory_Close(t *testing.T) {
	require.Equal(t, MemoryStatus{Limit: DefaultMemoryLimit}, Memory())
	keys, size := make([]uint64, 64*12), int64(HeaderSize+64*QuoteSize)
	for index := range keys {
		keys[index] = uint64(index + 1)
	}
	database, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: QuoteSize,
		FileSize: 64 * QuoteSize, Compression: CompressionS2, CacheFiles: 4, Prefetch: 2})
	defer freeFunc()
	require.NoError(t, err)
	require.NoError(t, database.Write(MakeSlice(makeQuotes(keys...))))
	require.NoError(t, database.Sync())
	evictDatabase(t, internalOf(database))
	require.Equal(t, keys, quoteKeys(readAll(t, database)))
	internalOf(database).prefetchers.Wait()
	status := Memory()
	require.Equal(t, 1, status.Databases)
	require.Equal(t, 4*size, status.Need)
	require.Equal(t, int64(loadedFiles(internalOf(database)))*size, status.Cached)
	require.Positive(t, status.Cached)
	require.LessOrEqual(t, status.Free, 2*size)
	require.Equal(t, max(runtime.GOMAXPROCS(0), 1), status.Slots)
	freeFunc()
	require.Equal(t, MemoryStatus{Limit: DefaultMemoryLimit}, Memory())
}

func TestMemory_Limit(t *testing.T) {
	defer SetMemoryLimit(DefaultMemoryLimit)
	keys, size := make([]uint64, 64*12), int64(HeaderSize+64*QuoteSize)
	for index := range keys {
		keys[index] = uint64(index + 1)
	}
	engines := make([]*database, 2)
	for index := range engines {
		database, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: QuoteSize,
			FileSize: 64 * QuoteSize, Compression: CompressionS2, CacheFiles: 8})
		defer freeFunc()
		require.NoError(t, err)
		require.NoError(t, database.Write(MakeSlice(makeQuotes(keys...))))
		require.NoError(t, database.Sync())
		evictDatabase(t, internalOf(database))
		require.Equal(t, keys, quoteKeys(readAll(t, database)))
		engines[index] = internalOf(database)
	}
	require.Equal(t, 16*size, Memory().Need)
	require.Equal(t, 16*size, Memory().Cached)
	require.Equal(t, 8, pool.cacheFiles(engines[0]))
	SetMemoryLimit(6 * size)
	require.Equal(t, 3, pool.cacheFiles(engines[0]))
	require.Eventually(t, func() bool {
		return loadedFiles(engines[0]) == 3 && loadedFiles(engines[1]) == 3
	}, 5*time.Second, 5*time.Millisecond)
	require.Equal(t, 6*size, Memory().Cached)
	SetMemoryLimit(2 * size)
	require.Equal(t, 2, pool.cacheFiles(engines[1]))
	require.Equal(t, keys, quoteKeys(readAll(t, engines[1])))
	require.LessOrEqual(t, loadedFiles(engines[1]), 2)
	{
		database, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: QuoteSize,
			FileSize: 64 * QuoteSize, Compression: CompressionNone, CacheFiles: 8})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, 24*size, Memory().Need)
		require.Equal(t, 2, pool.cacheFiles(internalOf(database)))
		freeFunc()
	}
	SetMemoryLimit(0)
	require.Equal(t, 8, pool.cacheFiles(engines[1]))
	require.Equal(t, keys, quoteKeys(readAll(t, engines[1])))
	require.Equal(t, 8, loadedFiles(engines[1]))
}

func TestNew_Config(t *testing.T) {
	t.Parallel()
	{
		path := filepath.Join(t.TempDir(), "db")
		database, freeFunc, err := New(path, modeNew, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, Config{Version: CurrentVersion, UUID: database.Config().UUID,
			FileSize: DefaultFileSize, RecordSize: QuoteSize, BatchSize: DefaultFileSize,
			BatchTimeout: DefaultTimeout, Compression: DefaultCompression(),
			CompressionLevel: DefaultLevel(CompressionDefault),
			CompressionDelay: DefaultCompressionDelay, CacheFiles: DefaultCacheFiles,
			Journal: JournalNone, JournalSize: DefaultJournalSize}, database.Config())
		require.FileExists(t, filepath.Join(path, ConfigName))
		_, freeFunc, err = New(path, modeNew, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.Error(t, err)
		database.Free()
		_, freeFunc, err = New(path, ModeReadOnly, Config{RecordSize: KeySize})
		defer freeFunc()
		require.Error(t, err)
		database, freeFunc, err = New(path, ModeReadOnly, Config{})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, QuoteSize, database.Config().RecordSize)
	}
	{
		_, freeFunc, err := New(t.TempDir(), modeNew, Config{})
		defer freeFunc()
		require.Error(t, err)
	}
	{
		_, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: KeySize - 1})
		defer freeFunc()
		require.Error(t, err)
	}
	{
		_, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: 2 * KeySize, FileSize: KeySize})
		defer freeFunc()
		require.Error(t, err)
	}
}

func TestNew_Identity(t *testing.T) {
	t.Parallel()
	{
		path := filepath.Join(t.TempDir(), "db")
		config := Config{RecordSize: QuoteSize, FileSize: 4 * QuoteSize, Provider: "dukascopy",
			Symbol: "EURUSD", Compression: CompressionNone, Journal: JournalSync}
		database, freeFunc, err := New(path, modeNew, config)
		defer freeFunc()
		require.NoError(t, err)
		uuid := readUUID(t, path)
		require.Equal(t, uuid.String(), database.Config().UUID)
		require.Equal(t, "dukascopy", database.Config().Provider)
		require.Equal(t, "EURUSD", database.Config().Symbol)
		require.NoError(t, database.Write(MakeSlice(makeQuotes(1, 2, 3, 4, 5, 6))))
		lock, err := os.ReadFile(filepath.Join(path, LockName))
		require.NoError(t, err)
		require.Equal(t, uuid.String()+"\n", string(lock))
		journal, err := os.ReadFile(filepath.Join(path, JournalName))
		require.NoError(t, err)
		require.Equal(t, JournalFileMagic, binary.NativeEndian.Uint64(journal))
		require.Equal(t, uuid[:], journal[KeySize:JournalHeaderSize])
		require.NoError(t, database.Sync())
		freeFunc()
		require.Len(t, dataNames(t, path), 2)
		for _, name := range dataNames(t, path) {
			data, err := os.ReadFile(filepath.Join(path, name))
			require.NoError(t, err)
			require.Equal(t, HeaderMagic, binary.NativeEndian.Uint64(data))
			require.Equal(t, uuid[:], data[UUIDOffset:FilterOffset])
		}
		reader, freeFunc, err := New(path, ModeReadOnly, Config{})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, uuid.String(), reader.Config().UUID)
		require.Equal(t, "dukascopy", reader.Config().Provider)
		require.Equal(t, "EURUSD", reader.Config().Symbol)
		require.NoError(t, reader.Check())
		require.Equal(t, []uint64{1, 2, 3, 4, 5, 6}, quoteKeys(readAll(t, reader)))
		freeFunc()
		other, err := NewUUID()
		require.NoError(t, err)
		require.NotEqual(t, uuid, other)
		_, freeFunc, err = New(path, ModeReadOnly, Config{UUID: other.String()})
		defer freeFunc()
		require.ErrorContains(t, err, "config does not match")
	}
	{
		path := filepath.Join(t.TempDir(), "db")
		uuid, err := NewUUID()
		require.NoError(t, err)
		database, freeFunc, err := New(path, modeNew, Config{RecordSize: QuoteSize,
			FileSize: 4 * QuoteSize, UUID: uuid.String(), Compression: CompressionZstd})
		defer freeFunc()
		require.NoError(t, err)
		require.NoError(t, database.Write(MakeSlice(makeQuotes(1, 2, 3, 4, 5, 6))))
		freeFunc()
		require.Equal(t, uuid, readUUID(t, path))
		require.Len(t, dataNames(t, path), 2)
		for _, name := range dataNames(t, path) {
			data, err := os.ReadFile(filepath.Join(path, name))
			require.NoError(t, err)
			require.Equal(t, PackedMagic, binary.NativeEndian.Uint64(data))
			require.Equal(t, uuid[:], data[UUIDOffset:FilterOffset])
		}
	}
	{
		_, freeFunc, err := New(filepath.Join(t.TempDir(), "db"), modeNew,
			Config{RecordSize: QuoteSize, UUID: "broken"})
		defer freeFunc()
		require.ErrorContains(t, err, "failed to parse database UUID")
		_, err = ParseUUID("00000000-0000-0000-0000-000000000000")
		require.ErrorContains(t, err, "UUID is zero")
		_, err = ParseUUID("0190a1b2-c3d4-4e5f-8a6b-7c8d9e0f1a2z")
		require.Error(t, err)
		uuid, err := ParseUUID("0190a1b2-c3d4-4e5f-8a6b-7c8d9e0f1a2b")
		require.NoError(t, err)
		require.Equal(t, "0190a1b2-c3d4-4e5f-8a6b-7c8d9e0f1a2b", uuid.String())
	}
}

func TestNew_Legacy(t *testing.T) {
	t.Parallel()
	path := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(path, LegacyName), []byte("version = 3\n"),
		0o644))
	logger := &testLogger{}
	_, freeFunc, err := New(path, ModeReadWrite|ModeCreate, Config{RecordSize: QuoteSize,
		Log: logger})
	defer freeFunc()
	require.ErrorContains(t, err, "has the old format")
	require.NoFileExists(t, filepath.Join(path, ConfigName))
	require.Contains(t, logger.text(), "ERROR database '"+path+"': database '"+path+
		"' has the old format")
	_, freeFunc, err = New(path, ModeReadOnly, Config{})
	defer freeFunc()
	require.ErrorContains(t, err, "has the old format")
}

func TestNew_Lock(t *testing.T) {
	t.Parallel()
	path := t.TempDir()
	database, freeFunc, err := New(path, modeNew, Config{RecordSize: QuoteSize})
	defer freeFunc()
	require.NoError(t, err)
	require.FileExists(t, filepath.Join(path, LockName))
	freeFunc()
	require.NoFileExists(t, filepath.Join(path, LockName))
	lock, err := os.Create(filepath.Join(path, LockName))
	require.NoError(t, err)
	defer lock.Close()
	{
		reopened, freeFunc, err := New(path, ModeReadWrite, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, database.Config(), reopened.Config())
		freeFunc()
	}
	lock, err = os.Create(filepath.Join(path, LockName))
	require.NoError(t, err)
	defer lock.Close()
	require.NoError(t, syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB))
	{
		_, freeFunc, err := New(path, ModeReadOnly, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.ErrorIs(t, err, syscall.EWOULDBLOCK)
	}
	require.NoError(t, lock.Close())
	{
		_, freeFunc, err := New(path, ModeReadOnly, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.NoError(t, err)
	}
}

func TestNew_Log(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "db")
	{
		logger := &testLogger{}
		database, freeFunc, err := New(path, modeNew, Config{RecordSize: QuoteSize, Log: logger})
		defer freeFunc()
		require.NoError(t, err)
		require.Contains(t, logger.text(), "DEBUG database '"+path+"': opened, UUID '"+
			readUUID(t, path).String()+"', 0 data files")
		require.NoError(t, database.Write(MakeSlice(makeQuotes(1, 2))))
		require.NotContains(t, logger.text(), "ERROR")
		require.Error(t, database.Write(MakeSlice(makeQuotes(4, 3))))
		require.Contains(t, logger.text(), "ERROR database '"+path+
			"': failed to check record order")
		_, err = database.Read(0, MakeSlice(make([]testMqlRate, 1)))
		require.Error(t, err)
		require.Contains(t, logger.text(), "failed to check target slice")
		freeFunc()
	}
	{
		logger := &testLogger{}
		reader, freeFunc, err := New(path, ModeReadOnly, Config{Log: logger})
		defer freeFunc()
		require.NoError(t, err)
		require.Error(t, reader.Write(MakeSlice(makeQuotes(5))))
		require.Error(t, reader.Sync())
		require.Error(t, reader.Compact())
		_, batchFree, err := reader.NewBatch()
		defer batchFree()
		require.Error(t, err)
		require.Len(t, logger.messages, 5)
		require.Equal(t, 4, strings.Count(logger.text(), "database is opened read-only"))
		freeFunc()
	}
	{
		reader, freeFunc, err := New(path, ModeReadOnly, Config{})
		defer freeFunc()
		require.NoError(t, err)
		require.Error(t, reader.Write(MakeSlice(makeQuotes(5))))
		require.Nil(t, reader.Config().Log)
	}
}

func TestNew_Mode(t *testing.T) {
	t.Parallel()
	path := t.TempDir()
	for _, mode := range []Mode{ModeReadWrite | Mode(os.O_APPEND), ModeAccess,
		ModeReadOnly | ModeCreate, ModeReadOnly | ModeTruncate, ModeReadWrite | ModeExclusive} {
		_, freeFunc, err := New(path, mode, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.Error(t, err)
	}
	{
		_, freeFunc, err := New(path, ModeReadWrite, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.ErrorIs(t, err, os.ErrNotExist)
	}
	{
		database, freeFunc, err := New(path, modeNew, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.NoError(t, err)
		require.NoError(t, database.Write(MakeSlice(makeQuotes(1, 2, 3))))
		_, otherFunc, err := New(path, ModeReadOnly, Config{RecordSize: QuoteSize})
		defer otherFunc()
		require.Error(t, err)
		freeFunc()
		require.NoFileExists(t, filepath.Join(path, LockName))
	}
	{
		_, freeFunc, err := New(path, modeNew, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.ErrorIs(t, err, os.ErrExist)
	}
	{
		_, freeFunc, err := New(path, ModeReadWrite, Config{RecordSize: KeySize})
		defer freeFunc()
		require.Error(t, err)
	}
	{
		reader, freeFunc, err := New(path, ModeReadOnly, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, 3, countRecords(t, reader))
		count, err := reader.Read(0, MakeSlice(make([]testTick, 3)))
		require.NoError(t, err)
		require.Equal(t, 3, count)
		require.Error(t, reader.Write(MakeSlice(makeQuotes(4))))
		freeFunc()
	}
	{
		writer, freeFunc, err := New(path, ModeWriteOnly|ModeCreate, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.NoError(t, err)
		require.NoError(t, writer.Write(MakeSlice(makeQuotes(4))))
		_, err = writer.Read(0, MakeSlice(make([]testTick, 1)))
		require.Error(t, err)
		freeFunc()
	}
	{
		cleared, freeFunc, err := New(path, ModeReadWrite|ModeTruncate, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.NoError(t, err)
		require.Zero(t, countRecords(t, cleared))
		require.Equal(t, QuoteSize, cleared.Config().RecordSize)
		require.FileExists(t, filepath.Join(path, ConfigName))
		require.NoError(t, cleared.Write(MakeSlice(makeQuotes(1))))
		require.Equal(t, 1, countRecords(t, cleared))
		freeFunc()
	}
}

func TestNew_Prefetch(t *testing.T) {
	t.Parallel()
	auto := min(runtime.NumCPU(), PrefetchS2, DefaultCacheFiles/2)
	expected := map[string]int{"": auto, CompressionDefault: auto, CompressionNone: PrefetchNone,
		CompressionS2: auto, CompressionZstd: PrefetchZstd, CompressionMisa77: auto,
		CompressionMisa77EC: auto}
	if !misa77.Available {
		delete(expected, CompressionMisa77)
		delete(expected, CompressionMisa77EC)
	}
	for compression, prefetch := range expected {
		database, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: QuoteSize,
			Compression: compression, Prefetch: PrefetchAuto})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, prefetch, database.Config().Prefetch)
		freeFunc()
	}
	path := t.TempDir()
	for prefetch, result := range map[int]int{0: 0, 5: 5, -7: auto} {
		database, freeFunc, err := New(path, ModeReadWrite|ModeCreate, Config{RecordSize: QuoteSize,
			Prefetch: prefetch})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, result, database.Config().Prefetch)
		require.Equal(t, DefaultCompression(), database.Config().Compression)
		freeFunc()
	}
	{
		database, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: QuoteSize,
			CacheFiles: 4, Prefetch: PrefetchAuto})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, min(runtime.NumCPU(), 2), database.Config().Prefetch)
	}
}

func TestNew_Recover(t *testing.T) {
	t.Parallel()
	path := t.TempDir()
	config := Config{RecordSize: QuoteSize, FileSize: 4 * QuoteSize, Compression: CompressionNone}
	database, freeFunc, err := New(path, modeNew, config)
	defer freeFunc()
	require.NoError(t, err)
	require.NoError(t, database.Write(MakeSlice(makeQuotes(1, 2, 3, 4, 5, 6, 7, 8))))
	freeFunc()
	require.NoError(t, os.Link(filepath.Join(path, makeFileName(5)),
		filepath.Join(path, makeFileName(6))))
	writeRaw(t, path, 4*QuoteSize, 1, 7, 8, 9)
	require.NoError(t, os.WriteFile(filepath.Join(path, makeFileName(20)), nil, 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(path, makeFileName(30)+TempSuffix), nil, 0o644))
	keys, target := []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9}, make([]testTick, 20)
	{
		reader, freeFunc, err := New(path, ModeReadOnly, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.NoError(t, err)
		count, err := reader.Read(0, MakeSlice(target))
		require.NoError(t, err)
		require.Equal(t, keys, quoteKeys(target[:count]))
		count, err = reader.Read(6, MakeSlice(target))
		require.NoError(t, err)
		require.Equal(t, keys[5:], quoteKeys(target[:count]))
		require.Error(t, reader.Check())
		require.Len(t, dataNames(t, path), 5)
		freeFunc()
	}
	{
		writer, freeFunc, err := New(path, ModeReadWrite, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.NoError(t, err)
		require.NoError(t, writer.Write(MakeSlice(makeQuotes(10))))
		count, err := writer.Read(0, MakeSlice(target))
		require.NoError(t, err)
		require.Equal(t, append(slices.Clone(keys), 10), quoteKeys(target[:count]))
		require.NoFileExists(t, filepath.Join(path, makeFileName(30)+TempSuffix))
		freeFunc()
	}
	{
		writeRaw(t, path, 4*QuoteSize, 0, 40)
		name := filepath.Join(path, makeFileName(40))
		data, err := os.ReadFile(name)
		require.NoError(t, err)
		data[0] ^= 0xff
		require.NoError(t, os.WriteFile(name, data, 0o644))
		reader, freeFunc, err := New(path, ModeReadOnly, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.NoError(t, err)
		_, err = reader.Read(40, MakeSlice(target))
		require.Error(t, err)
		freeFunc()
	}
	{
		writeRaw(t, path, QuoteSize, 0, 40)
		reader, freeFunc, err := New(path, ModeReadOnly, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.NoError(t, err)
		_, err = reader.Read(40, MakeSlice(target))
		require.Error(t, err)
	}
}

func TestNew_Reopen(t *testing.T) {
	t.Parallel()
	path := t.TempDir()
	database, freeFunc, err := New(path, modeNew, Config{RecordSize: QuoteSize,
		FileSize: 4 * QuoteSize})
	defer freeFunc()
	require.NoError(t, err)
	require.NoError(t, database.Write(MakeSlice(makeQuotes(1, 2, 3, 4, 5, 6, 7, 8, 9, 10))))
	require.NoError(t, database.Sync())
	entries, err := os.ReadDir(path)
	require.NoError(t, err)
	require.Len(t, entries, 5)
	require.Equal(t, "00000000000000000001", entries[0].Name())
	require.Equal(t, "00000000000000000005", entries[1].Name())
	require.Equal(t, "00000000000000000009", entries[2].Name())
	freeFunc()
	reopened, freeFunc, err := New(path, ModeReadWrite, Config{RecordSize: QuoteSize})
	defer freeFunc()
	require.NoError(t, err)
	require.Equal(t, 10, countRecords(t, reopened))
	require.Equal(t, database.Config(), reopened.Config())
	require.NoError(t, reopened.Write(MakeSlice(makeQuotes(10))))
	require.Equal(t, 10, countRecords(t, reopened))
	require.NoError(t, reopened.Write(MakeSlice(makeQuotes(11))))
	require.Equal(t, 11, countRecords(t, reopened))
	{
		_, freeFunc, err := New(t.TempDir(), ModeReadWrite, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.Error(t, err)
	}
}

func TestNew_Version(t *testing.T) {
	t.Parallel()
	path := t.TempDir()
	config := []byte("file_size = 96\nrecord_size = 24\n")
	require.NoError(t, os.WriteFile(filepath.Join(path, ConfigName), config, 0o644))
	{
		_, freeFunc, err := New(path, ModeReadOnly, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.ErrorContains(t, err, "has no version")
	}
	config = append([]byte("version = 2\n"), config...)
	require.NoError(t, os.WriteFile(filepath.Join(path, ConfigName), config, 0o644))
	{
		_, freeFunc, err := New(path, ModeReadWrite, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.ErrorContains(t, err, "unsupported version (2)")
		require.ErrorContains(t, err, "expected (6)")
	}
	config[len("version = ")] = '6'
	require.NoError(t, os.WriteFile(filepath.Join(path, ConfigName), config, 0o644))
	{
		_, freeFunc, err := New(path, ModeReadOnly, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.ErrorContains(t, err, "failed to parse UUID")
	}
	config = append(config, "uuid = \"0190a1b2-c3d4-4e5f-8a6b-7c8d9e0f1a2b\"\n"...)
	require.NoError(t, os.WriteFile(filepath.Join(path, ConfigName), config, 0o644))
	{
		reader, freeFunc, err := New(path, ModeReadOnly, Config{RecordSize: QuoteSize})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, CurrentVersion, reader.Config().Version)
		require.Zero(t, countRecords(t, reader))
	}
}

func TestRead_Allocations(t *testing.T) {
	database, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: QuoteSize,
		FileSize: 64 * QuoteSize})
	defer freeFunc()
	require.NoError(t, err)
	keys := make([]uint64, 100)
	for index := range keys {
		keys[index] = uint64(index + 1)
	}
	require.NoError(t, database.Write(MakeSlice(makeQuotes(keys...))))
	target := make([]testTick, 50)
	allocations := testing.AllocsPerRun(100, func() {
		count, err := database.Read(40, MakeSlice(target))
		if err != nil || count != len(target) {
			panic("unexpected read result")
		}
	})
	require.Zero(t, allocations)
}

func TestRead_Foreign(t *testing.T) {
	t.Parallel()
	testForeign(t, Config{Compression: CompressionNone}, HeaderMagic)
}

func TestRead_ForeignPacked(t *testing.T) {
	t.Parallel()
	testForeign(t, Config{Compression: CompressionS2}, S2Magic)
}

func testForeign(t *testing.T, config Config, magic uint64) {
	root := t.TempDir()
	config.RecordSize, config.FileSize = QuoteSize, 4*QuoteSize
	foreign, own := filepath.Join(root, "foreign"), filepath.Join(root, "own")
	{
		database, freeFunc, err := New(foreign, modeNew, config)
		defer freeFunc()
		require.NoError(t, err)
		require.NoError(t, database.Write(MakeSlice(makeQuotes(11, 12, 13, 14))))
		freeFunc()
		database, freeFunc, err = New(own, modeNew, config)
		defer freeFunc()
		require.NoError(t, err)
		require.NoError(t, database.Write(MakeSlice(makeQuotes(1, 2, 3, 4, 21, 22, 23, 24))))
		freeFunc()
	}
	name, keys := makeFileName(11), []uint64{1, 2, 3, 4, 21, 22, 23, 24}
	data, err := os.ReadFile(filepath.Join(foreign, name))
	require.NoError(t, err)
	require.Equal(t, magic, binary.NativeEndian.Uint64(data))
	require.NoError(t, os.WriteFile(filepath.Join(own, name), data, 0o644))
	{
		logger := &testLogger{}
		reader, freeFunc, err := New(own, ModeReadOnly, Config{Log: logger})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, keys, quoteKeys(readAll(t, reader)))
		require.Contains(t, logger.text(), "WARN database '"+own+"': data file '"+
			filepath.Join(own, name)+"' belongs to database '"+readUUID(t, foreign).String()+
			"', it is skipped")
		freeFunc()
		kept, err := os.ReadFile(filepath.Join(own, name))
		require.NoError(t, err)
		require.Equal(t, data, kept)
	}
	{
		logger := &testLogger{}
		database, freeFunc, err := New(own, ModeReadWrite, Config{Log: logger})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, keys, quoteKeys(readAll(t, database)))
		require.Contains(t, logger.text(), "WARN database '"+own+"': data file '"+
			filepath.Join(own, name)+"' belongs to database '"+readUUID(t, foreign).String()+
			"', it is removed")
		require.NoError(t, database.Check())
		require.NoError(t, database.Write(MakeSlice(makeQuotes(12))))
		require.NoError(t, database.Check())
		require.NoError(t, database.Sync())
		require.Equal(t, 1, strings.Count(logger.text(), "belongs to database"))
		freeFunc()
	}
	{
		logger := &testLogger{}
		reader, freeFunc, err := New(own, ModeReadOnly, Config{Log: logger})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, slices.Insert(keys, 4, 12), quoteKeys(readAll(t, reader)))
		require.NoError(t, reader.Check())
		require.NotContains(t, logger.text(), "belongs to database")
		uuid := readUUID(t, own)
		for _, name := range dataNames(t, own) {
			data, err := os.ReadFile(filepath.Join(own, name))
			require.NoError(t, err)
			require.Equal(t, uuid[:], data[UUIDOffset:FilterOffset])
		}
	}
}

func TestRead_Prefetch(t *testing.T) {
	keys := make([]uint64, 2000)
	for index := range keys {
		keys[index] = uint64(1 + 3*index)
	}
	for _, compression := range []string{CompressionNone, CompressionZstd, CompressionS2} {
		database, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: QuoteSize,
			FileSize: 64 * QuoteSize, Compression: compression, CacheFiles: 8, Prefetch: 3})
		defer freeFunc()
		require.NoError(t, err)
		require.NoError(t, database.Write(MakeSlice(makeQuotes(keys...))))
		require.NoError(t, database.Sync())
		evictDatabase(t, internalOf(database))
		var group sync.WaitGroup
		results := make([][]uint64, 16)
		for worker := range results {
			group.Go(func() {
				target := make([]testTick, 50)
				for key := uint64(worker % 4); ; key = target[len(target)-1].Time.Microsecond() + 1 {
					if count, err := database.Read(key, MakeSlice(target)); err != nil || count == 0 {
						return
					} else {
						target = target[:count]
						results[worker] = append(results[worker], quoteKeys(target)...)
					}
				}
			})
		}
		group.Wait()
		for worker, result := range results {
			require.Equal(t, keys[min(worker%4/2, 1):], result)
		}
		internalOf(database).prefetchers.Wait()
		status := Memory()
		require.LessOrEqual(t, loadedFiles(internalOf(database)), 8)
		require.LessOrEqual(t, status.Free, 2*int64(HeaderSize+64*QuoteSize))
		require.LessOrEqual(t, status.Scratch, ScratchBuffers)
		require.NoError(t, database.Write(MakeSlice(makeQuotes(2, 5))))
		require.Equal(t, len(keys)+2, len(readAll(t, database)))
		freeFunc()
	}
}

func TestRead_Quotes(t *testing.T) {
	t.Parallel()
	database, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: QuoteSize,
		FileSize: 4 * QuoteSize})
	defer freeFunc()
	require.NoError(t, err)
	source := makeQuotes(2, 4, 6, 8, 10, 12, 14, 16, 18, 20)
	require.NoError(t, database.Write(MakeSlice(source[:3])))
	require.NoError(t, database.Write(MakeSlice(source[3:])))
	{
		target := make([]testTick, 4)
		count, err := database.Read(5, MakeSlice(target))
		require.NoError(t, err)
		require.Equal(t, 4, count)
		require.Equal(t, []uint64{6, 8, 10, 12}, quoteKeys(target))
		require.Equal(t, source[2:6], target)
	}
	{
		target := make([]testTick, 4)
		count, err := database.Read(0, MakeSlice(target))
		require.NoError(t, err)
		require.Equal(t, 4, count)
		require.Equal(t, []uint64{2, 4, 6, 8}, quoteKeys(target))
	}
	{
		target := make([]testTick, 4)
		count, err := database.Read(18, MakeSlice(target))
		require.NoError(t, err)
		require.Equal(t, 2, count)
		require.Equal(t, []uint64{18, 20}, quoteKeys(target[:count]))
	}
	{
		target := make([]testTick, 20)
		count, err := database.Read(1, MakeSlice(target))
		require.NoError(t, err)
		require.Equal(t, 10, count)
		require.Equal(t, source, target[:count])
	}
	{
		target := make([]testTick, 4)
		count, err := database.Read(21, MakeSlice(target))
		require.NoError(t, err)
		require.Zero(t, count)
	}
	{
		count, err := database.Read(1, MakeSlice(make([]uint64, 1)))
		require.Error(t, err)
		require.Zero(t, count)
	}
}

func TestStatus_Closed(t *testing.T) {
	t.Parallel()
	path := t.TempDir()
	instance, freeFunc, err := New(path, modeNew, Config{RecordSize: QuoteSize,
		FileSize: 4 * QuoteSize, Compression: CompressionNone})
	defer freeFunc()
	require.NoError(t, err)
	require.NoError(t, instance.Write(MakeSlice(makeQuotes(1, 2, 3, 4, 5, 6))))
	engine := instance.(*database)
	{
		halt := make(chan struct{})
		close(halt)
		_, err := engine.collectStatus(halt)
		require.ErrorContains(t, err, "database is closed")
	}
	{
		var group sync.WaitGroup
		results := make([]Status, 8)
		for index := range results {
			group.Go(func() {
				status, err := instance.Status()
				require.NoError(t, err)
				results[index] = status
			})
		}
		group.Wait()
		for _, status := range results {
			require.Equal(t, 2, status.Files)
			require.Equal(t, int64(6), status.Records)
		}
	}
	{
		logger := &testLogger{}
		engine.log = logger
		freeFunc()
		_, err := instance.Status()
		require.ErrorContains(t, err, "series.Status failed")
		require.ErrorContains(t, err, "database is closed")
		require.Contains(t, logger.text(), "ERROR database '"+path+"': database is closed")
		freeFunc()
	}
	{
		broken := &database{path: filepath.Join(path, "missing"), log: NilLogger{}}
		broken.statusHalt = make(chan struct{})
		_, err := broken.Status()
		require.ErrorContains(t, err, "failed to read directory")
		broken.stopStatus()
	}
}

func TestStatus_Files(t *testing.T) {
	t.Parallel()
	{
		path := t.TempDir()
		instance, freeFunc, err := New(path, modeNew, Config{RecordSize: QuoteSize,
			FileSize: 4 * QuoteSize, Compression: CompressionNone})
		defer freeFunc()
		require.NoError(t, err)
		status, err := instance.Status()
		require.NoError(t, err)
		require.Equal(t, Status{Path: path, Modified: status.Modified}, status)
		require.False(t, status.Modified.IsZero())
		require.NoError(t, instance.Write(MakeSlice(makeQuotes(1, 2, 3, 4, 5, 6, 7, 8, 9, 10))))
		status, err = instance.Status()
		require.NoError(t, err)
		require.Equal(t, path, status.Path)
		require.Equal(t, 3, status.Files)
		require.Equal(t, 0, status.Packed)
		require.Equal(t, 0, status.Skipped)
		require.Equal(t, int64(10), status.Records)
		require.Equal(t, int64(10*QuoteSize), status.DataSize)
		require.Equal(t, int64(3*(HeaderSize+4*QuoteSize)), status.FileSize)
		require.Positive(t, status.DiskSize)
		require.WithinDuration(t, time.Now(), status.Modified, time.Minute)
		require.NoError(t, instance.Write(MakeSlice(makeQuotes(11, 12))))
		status, err = instance.Status()
		require.NoError(t, err)
		require.Equal(t, int64(12), status.Records)
		freeFunc()
		reader, freeFunc, err := New(path, ModeReadOnly, Config{})
		defer freeFunc()
		require.NoError(t, err)
		status, err = reader.Status()
		require.NoError(t, err)
		require.Equal(t, 3, status.Files)
		require.Equal(t, int64(12), status.Records)
		require.Empty(t, internalOf(reader).files[0].data)
	}
	{
		path := t.TempDir()
		instance, freeFunc, err := New(path, modeNew, Config{RecordSize: QuoteSize,
			FileSize: 4 * QuoteSize, Compression: CompressionS2})
		defer freeFunc()
		require.NoError(t, err)
		require.NoError(t, instance.Write(MakeSlice(makeQuotes(1, 2, 3, 4, 5, 6, 7, 8, 9, 10))))
		status, err := instance.Status()
		require.NoError(t, err)
		require.Equal(t, 3, status.Files)
		require.Contains(t, []int64{0, 4, 8}, status.Records)
		require.NoError(t, instance.Sync())
		status, err = instance.Status()
		require.NoError(t, err)
		require.Equal(t, 3, status.Files)
		require.Equal(t, 3, status.Packed)
		require.Equal(t, int64(10), status.Records)
		require.Equal(t, int64(10*QuoteSize), status.DataSize)
		require.Greater(t, status.FileSize, int64(3*HeaderSize))
		require.Equal(t, []uint64{4, 4, 2}, headerCounts(t, path))
	}
}

func TestStatus_Skipped(t *testing.T) {
	t.Parallel()
	path := t.TempDir()
	instance, freeFunc, err := New(path, modeNew, Config{RecordSize: QuoteSize,
		FileSize: 4 * QuoteSize, Compression: CompressionNone})
	defer freeFunc()
	require.NoError(t, err)
	require.NoError(t, instance.Write(MakeSlice(makeQuotes(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12,
		13, 14))))
	freeFunc()
	names := dataNames(t, path)
	require.Len(t, names, 4)
	patch := func(name string, offset int, value uint64) {
		data, err := os.ReadFile(filepath.Join(path, name))
		require.NoError(t, err)
		binary.NativeEndian.PutUint64(data[offset:], value)
		require.NoError(t, os.WriteFile(filepath.Join(path, name), data, 0o644))
	}
	patch(names[0], UUIDOffset, 1)
	patch(names[1], 0, 0x1122334455667788)
	patch(names[2], CountOffset, 5)
	require.NoError(t, os.WriteFile(filepath.Join(path, makeFileName(100)), []byte{1}, 0o644))
	require.NoError(t, os.Mkdir(filepath.Join(path, makeFileName(200)), 0o755))
	reader, freeFunc, err := New(path, ModeReadOnly, Config{})
	defer freeFunc()
	require.NoError(t, err)
	status, err := reader.Status()
	require.NoError(t, err)
	require.Equal(t, 2, status.Files)
	require.Equal(t, 3, status.Skipped)
	require.Equal(t, int64(2), status.Records)
	require.Equal(t, int64(HeaderSize+4*QuoteSize+1), status.FileSize)
	{
		var result Status
		engine := internalOf(reader)
		engine.countFile(filepath.Join(path, "missing"), make([]byte, HeaderSize), &result)
		require.Equal(t, Status{Skipped: 1}, result)
		engine.countFile(path, make([]byte, HeaderSize), &result)
		require.Equal(t, Status{Skipped: 2}, result)
	}
}

func TestSync_Files(t *testing.T) {
	t.Parallel()
	path := t.TempDir()
	instance, freeFunc, err := New(path, modeNew, Config{RecordSize: QuoteSize,
		FileSize: 4 * QuoteSize})
	defer freeFunc()
	require.NoError(t, err)
	require.NoError(t, instance.Sync())
	require.NoError(t, instance.Write(MakeSlice(makeQuotes(10, 20, 30, 40, 50))))
	engine := instance.(*database)
	require.True(t, engine.files[0].dirty)
	require.NoError(t, instance.Sync())
	require.False(t, engine.files[0].dirty)
	require.False(t, engine.files[1].dirty)
	require.NoError(t, instance.Write(MakeSlice(makeQuotes(20, 25))))
	require.True(t, slices.ContainsFunc(engine.files, func(file dataFile) bool { return file.dirty }))
	require.NoError(t, instance.Compact())
	require.NoError(t, instance.Sync())
	require.False(t, slices.ContainsFunc(engine.files, func(file dataFile) bool { return file.dirty }))
	require.Equal(t, []uint64{10, 20, 25, 30, 40, 50}, quoteKeys(readAll(t, instance)))
	require.NoError(t, syncData(nil))
	require.Error(t, syncData(make([]byte, 1)))
	freeFunc()
	reader, freeFunc, err := New(path, ModeReadOnly, Config{RecordSize: QuoteSize})
	defer freeFunc()
	require.NoError(t, err)
	require.Error(t, reader.Sync())
}

func TestValidateConfig_Values(t *testing.T) {
	t.Parallel()
	require.NoError(t, ValidateConfig(DefaultConfig()))
	require.NoError(t, ValidateConfig(Config{}))
	require.Equal(t, DefaultCompression(), DefaultConfig().Compression)
	require.Equal(t, DefaultLevel(CompressionDefault), DefaultConfig().CompressionLevel)
	require.Equal(t, PrefetchAuto, DefaultConfig().Prefetch)
	require.Error(t, ValidateConfig(Config{FileSize: -1}))
	require.Error(t, ValidateConfig(Config{Prefetch: -2}))
	require.Error(t, ValidateConfig(Config{RecordSize: 24, FileSize: 8}))
	require.Error(t, ValidateConfig(Config{Compression: "lz4"}))
	require.Error(t, ValidateConfig(Config{CompressionLevel: "slow"}))
	require.Error(t, ValidateConfig(Config{Journal: "async"}))
	require.NoError(t, ValidateConfig(Config{Compression: CompressionDefault, Journal: JournalSync}))
}

func TestWrite_Allocations(t *testing.T) {
	database, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: QuoteSize})
	defer freeFunc()
	require.NoError(t, err)
	source := makeQuotes(make([]uint64, 10)...)
	key := uint64(0)
	allocations := testing.AllocsPerRun(100, func() {
		for index := range source {
			key++
			source[index].Time = testNewTime(key, 0)
		}
		if err := database.Write(MakeSlice(source)); err != nil {
			panic(err)
		}
	})
	require.Zero(t, allocations)
	require.Equal(t, 1010, countRecords(t, database))
}

func TestWrite_Errors(t *testing.T) {
	t.Parallel()
	database, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: QuoteSize})
	defer freeFunc()
	require.NoError(t, err)
	require.Error(t, database.Write(MakeSlice(make([]byte, QuoteSize+1))))
	require.Error(t, database.Write(MakeSlice(makeQuotes(3, 2))))
	require.Error(t, database.Write(MakeSlice(makeQuotes(3, 3))))
	require.NoError(t, database.Write(MakeSlice[testTick](nil)))
	require.Zero(t, countRecords(t, database))
}

func TestWrite_Failures(t *testing.T) {
	t.Parallel()
	prepare := func(keys ...uint64) (Database, FreeFunc, string) {
		path := t.TempDir()
		database, freeFunc, err := New(path, modeNew, Config{RecordSize: QuoteSize,
			FileSize: 4 * QuoteSize})
		require.NoError(t, err)
		require.NoError(t, database.Write(MakeSlice(makeQuotes(keys...))))
		return database, freeFunc, path
	}
	{
		database, freeFunc, path := prepare(10, 20, 30, 40, 50, 60, 70, 80)
		defer freeFunc()
		require.NoError(t, os.WriteFile(filepath.Join(path, makeFileName(40)), nil, 0o644))
		require.Error(t, database.Write(MakeSlice(makeQuotes(25))))
	}
	{
		database, freeFunc, path := prepare(10, 20, 30, 40, 50, 60, 70, 80)
		defer freeFunc()
		require.NoError(t, database.Write(MakeSlice(makeQuotes(15))))
		require.Equal(t, []string{makeFileName(10), makeFileName(40), makeFileName(50)},
			dataNames(t, path))
		require.NoError(t, database.Write(MakeSlice(makeQuotes(20, 30))))
		require.Equal(t, []uint64{10, 15, 20, 30, 40, 50, 60, 70, 80},
			quoteKeys(readAll(t, database)))
		require.Len(t, dataNames(t, path), 3)
	}
	{
		database, freeFunc, path := prepare(10, 20, 30, 40)
		defer freeFunc()
		require.NoError(t, os.WriteFile(filepath.Join(path, makeFileName(90)), nil, 0o644))
		require.Error(t, database.Write(MakeSlice(makeQuotes(90))))
		require.NoError(t, os.WriteFile(filepath.Join(path, makeFileName(5)), nil, 0o644))
		require.Error(t, database.Write(MakeSlice(makeQuotes(5))))
	}
	{
		database, freeFunc, path := prepare(10, 20, 30, 40, 50)
		defer freeFunc()
		require.NoError(t, database.Write(MakeSlice(makeQuotes(25))))
		require.NoError(t, os.Mkdir(filepath.Join(path, makeFileName(40)+MergeSuffix), 0o755))
		require.Error(t, database.Compact())
		require.NoError(t, os.Remove(filepath.Join(path, makeFileName(40)+MergeSuffix)))
		require.NoError(t, database.Compact())
		require.Equal(t, []uint64{10, 20, 25, 30, 40, 50}, quoteKeys(readAll(t, database)))
		require.Equal(t, []string{makeFileName(10), makeFileName(40)}, dataNames(t, path))
	}
}

func TestWrite_HeaderCount(t *testing.T) {
	t.Parallel()
	path := t.TempDir()
	config := Config{RecordSize: QuoteSize, FileSize: 4 * QuoteSize, Compression: CompressionNone}
	instance, freeFunc, err := New(path, modeNew, config)
	defer freeFunc()
	require.NoError(t, err)
	{
		require.NoError(t, instance.Write(MakeSlice(makeQuotes(10, 20, 30))))
		require.Equal(t, []uint64{3}, headerCounts(t, path))
		require.NoError(t, instance.Write(MakeSlice(makeQuotes(40, 50, 60))))
		require.Equal(t, []uint64{4, 2}, headerCounts(t, path))
		require.NoError(t, instance.Write(MakeSlice(makeQuotes(15, 25))))
		require.Equal(t, []uint64{4, 2, 2}, headerCounts(t, path))
		require.NoError(t, instance.Write(MakeSlice(makeQuotes(20, 25))))
		require.Equal(t, []uint64{4, 2, 2}, headerCounts(t, path))
		require.NoError(t, instance.Check())
		require.NoError(t, instance.Compact())
		require.Equal(t, []uint64{4, 4}, headerCounts(t, path))
		require.NoError(t, instance.Write(MakeSlice(makeQuotes(70))))
		require.Equal(t, []uint64{4, 4, 1}, headerCounts(t, path))
		require.NoError(t, instance.Check())
	}
	{
		engine := instance.(*database)
		binary.NativeEndian.PutUint64(engine.files[0].data[CountOffset:], 3)
		require.ErrorContains(t, instance.Check(), "header record count (3) does not match (4)")
		freeFunc()
		require.Equal(t, []uint64{3, 4, 1}, headerCounts(t, path))
		reader, freeFunc, err := New(path, ModeReadOnly, Config{})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, []uint64{10, 15, 20, 25, 30, 40, 50, 60, 70}, quoteKeys(readAll(t, reader)))
		freeFunc()
		require.Equal(t, []uint64{3, 4, 1}, headerCounts(t, path))
	}
	{
		instance, freeFunc, err := New(path, ModeReadWrite, Config{})
		defer freeFunc()
		require.NoError(t, err)
		require.Equal(t, []uint64{10, 15, 20, 25, 30, 40, 50, 60, 70}, quoteKeys(readAll(t, instance)))
		require.Equal(t, []uint64{4, 4, 1}, headerCounts(t, path))
		freeFunc()
		require.Equal(t, []uint64{4, 4, 1}, headerCounts(t, path))
	}
}

func TestWrite_Insert(t *testing.T) {
	t.Parallel()
	path := t.TempDir()
	database, freeFunc, err := New(path, modeNew, Config{RecordSize: QuoteSize,
		FileSize: 4 * QuoteSize})
	defer freeFunc()
	require.NoError(t, err)
	expected := []uint64{}
	insert := func(keys ...uint64) {
		require.NoError(t, database.Write(MakeSlice(makeQuotes(keys...))))
		for _, key := range keys {
			if index, found := slices.BinarySearch(expected, key); !found {
				expected = slices.Insert(expected, index, key)
			}
		}
		require.Equal(t, expected, quoteKeys(readAll(t, database)))
	}
	insert(10, 20, 30, 40, 50, 60, 70, 80)
	insert(5)
	insert(1, 2, 3)
	insert(45)
	insert(41, 42, 43, 44, 46, 47, 48, 49)
	insert(25, 35, 55, 65, 75, 85, 95)
	insert(1, 100)
	insert(56, 57, 58, 59, 61, 62, 63, 64, 66, 67, 68, 69, 71, 72, 73, 74, 76, 77, 78, 79)
	{
		source := makeQuotes(20, 30, 31, 200)
		for index := range source {
			source[index].Price.Bid = -1
		}
		require.NoError(t, database.Write(MakeSlice(source)))
		index, _ := slices.BinarySearch(expected, 31)
		expected = append(slices.Insert(expected, index, 31), 200)
		result := readAll(t, database)
		require.Equal(t, expected, quoteKeys(result))
		for _, item := range result {
			key := item.Time.Microsecond()
			require.Equal(t, testDouble(key), item.Price.Ask)
			if key == 20 || key == 30 || key == 31 || key == 200 {
				require.Equal(t, testDouble(-1), item.Price.Bid)
			} else {
				require.Equal(t, testDouble(key)/2, item.Price.Bid)
			}
		}
	}
	require.NoError(t, database.Compact())
	require.Equal(t, expected, quoteKeys(readAll(t, database)))
	freeFunc()
	reopened, freeFunc, err := New(path, ModeReadWrite, Config{RecordSize: QuoteSize})
	defer freeFunc()
	require.NoError(t, err)
	require.Equal(t, expected, quoteKeys(readAll(t, reopened)))
	require.NoError(t, reopened.Write(MakeSlice(makeQuotes(300))))
	require.Equal(t, len(expected)+1, countRecords(t, reopened))
}

func TestWrite_Merge(t *testing.T) {
	t.Parallel()
	testMerge(t, Config{Compression: CompressionNone})
}

func TestWrite_MergePacked(t *testing.T) {
	t.Parallel()
	testMerge(t, Config{Compression: CompressionZstd, CacheFiles: 2})
}

func testMerge(t *testing.T, config Config) {
	config.RecordSize = QuoteSize
	path := diskDir(t)
	database, freeFunc, err := New(path, modeNew, config)
	defer freeFunc()
	require.NoError(t, err)
	capacity := DefaultFileSize / QuoteSize
	count := 6*capacity + capacity/3
	fillDatabase(t, database, count, 2)
	require.Len(t, dataNames(t, path), 7)
	model := make(map[uint64]testDouble, 2*count)
	for index := range count {
		key := uint64(2 * (index + 1))
		model[key] = testDouble(key) / 2
	}
	generation := testDouble(0)
	merge := func(first, last, step uint64) {
		generation--
		source := []testTick{}
		for key := first; key <= last; key += step {
			source = append(source, testTick{Time: testNewTime(key, 0),
				Price: testPrice{Ask: testDouble(key), Bid: generation}})
			model[key] = generation
		}
		require.NoError(t, database.Write(MakeSlice(source)))
	}
	verify := func(database Database) {
		result := readAll(t, database)
		require.Len(t, result, len(model))
		for index, item := range result {
			key, previous := item.Time.Microsecond(), uint64(0)
			if index != 0 {
				previous = result[index-1].Time.Microsecond()
			}
			if item.Price.Ask != testDouble(key) || item.Price.Bid != model[key] ||
				(index != 0 && previous >= key) {
				require.Failf(t, "unexpected record", "record %v key %v %+v", index, key, item)
			}
		}
	}
	merge(uint64(capacity)-1001, uint64(capacity)+3001, 1)
	verify(database)
	merge(2, uint64(4*capacity), 2)
	verify(database)
	merge(uint64(3*capacity)+1, uint64(5*capacity)+1, 2)
	verify(database)
	merge(uint64(2*count)-5001, uint64(2*count)+20000, 3)
	verify(database)
	merge(1, uint64(2*count)+30000, 7)
	verify(database)
	files := len(dataNames(t, path))
	require.NoError(t, database.Compact())
	require.LessOrEqual(t, len(dataNames(t, path)), files)
	verify(database)
	freeFunc()
	reopened, freeFunc, err := New(path, ModeReadWrite, config)
	defer freeFunc()
	require.NoError(t, err)
	verify(reopened)
	t.Logf("records %v, files %v -> %v", len(model), files, len(dataNames(t, path)))
}

func TestWrite_MqlRates(t *testing.T) {
	t.Parallel()
	size := int(unsafe.Sizeof(testMqlRate{}))
	database, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: size, FileSize: 4 * size})
	defer freeFunc()
	require.NoError(t, err)
	source := make([]testMqlRate, 6)
	for index := range source {
		source[index] = testMqlRate{Time: testDatetime(index + 1), Close: testDouble(index),
			TickVol: testLong(index), Spread: testInt(index), Vol: testLong(index)}
	}
	require.NoError(t, database.Write(MakeSlice(source)))
	require.Error(t, database.Write(MakeSlice(makeQuotes(7))))
	target := make([]testMqlRate, 10)
	count, err := database.Read(3, MakeSlice(target))
	require.NoError(t, err)
	require.Equal(t, 4, count)
	require.Equal(t, source[2:], target[:count])
	_, err = database.Read(0, MakeSlice(make([]testTick, 1)))
	require.Error(t, err)
}

func TestWrite_Packing(t *testing.T) {
	keys := make([]uint64, 64*12)
	for index := range keys {
		keys[index] = uint64(2 * (index + 1))
	}
	expected := slices.Sorted(slices.Values(append(slices.Clone(keys), 3, 5, 7)))
	{
		path := t.TempDir()
		database, freeFunc, err := New(path, modeNew, Config{RecordSize: QuoteSize,
			FileSize: 64 * QuoteSize, Compression: CompressionDefault, CacheFiles: 4})
		defer freeFunc()
		require.NoError(t, err)
		require.NoError(t, database.Write(MakeSlice(makeQuotes(keys...))))
		require.Equal(t, max(runtime.GOMAXPROCS(0), 1), Memory().Slots)
		require.NoError(t, database.Write(MakeSlice(makeQuotes(3, 5, 7))))
		require.NoError(t, database.Sync())
		require.Equal(t, expected, quoteKeys(readAll(t, database)))
		freeFunc()
		reader, readerFunc, err := New(path, ModeReadOnly, Config{})
		defer readerFunc()
		require.NoError(t, err)
		require.Equal(t, expected, quoteKeys(readAll(t, reader)))
	}
	{
		path := t.TempDir()
		database, freeFunc, err := New(path, modeNew, Config{RecordSize: QuoteSize,
			FileSize: 4 * QuoteSize, Compression: CompressionS2, CacheFiles: 2})
		defer freeFunc()
		require.NoError(t, err)
		blocker := filepath.Join(path, makeFileName(1)+TempSuffix)
		require.NoError(t, os.Mkdir(blocker, 0o755))
		require.NoError(t, database.Write(MakeSlice(makeQuotes(1, 2, 3, 4, 5, 6, 7, 8))))
		require.ErrorContains(t, database.Write(MakeSlice(makeQuotes(9))), "in the background")
		require.NoError(t, os.Remove(blocker))
		require.NoError(t, database.Sync())
		require.Equal(t, []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9}, quoteKeys(readAll(t, database)))
	}
}

func TestWrite_RecordSize(t *testing.T) {
	t.Parallel()
	database, freeFunc, err := New(t.TempDir(), modeNew,
		Config{RecordSize: KeySize, FileSize: 3 * KeySize})
	defer freeFunc()
	require.NoError(t, err)
	keys := []uint64{100, 101, 102, 103, 104}
	require.NoError(t, database.Write(MakeSlice(keys)))
	require.Error(t, database.Write(MakeSlice(makeQuotes(200))))
	_, err = database.Read(0, MakeSlice(make([]testTick, 1)))
	require.Error(t, err)
	buffer := make([]uint64, 2)
	count, err := database.Read(102, MakeSlice(buffer))
	require.NoError(t, err)
	require.Equal(t, 2, count)
	require.Equal(t, keys[2:4], buffer)
}

// NOTE: Readers of a packed database with a small cache unpack and copy files at the same time,
// every file pinned while it is read: each gets its records whole while the others make the
// cache trim (run with -race).
func TestRead_ParallelUnpack(t *testing.T) {
	t.Parallel()
	keys := make([]uint64, 6000)
	for index := range keys {
		keys[index] = uint64(1 + 3*index)
	}
	for _, compression := range availableCodecs(CompressionS2, CompressionZstd,
		CompressionMisa77) {
		database, freeFunc, err := New(t.TempDir(), modeNew, Config{RecordSize: QuoteSize,
			FileSize: 64 * QuoteSize, Compression: compression, CacheFiles: 2, Prefetch: 0})
		defer freeFunc()
		require.NoError(t, err)
		expected := makeQuotes(keys...)
		require.NoError(t, database.Write(MakeSlice(expected)))
		require.NoError(t, database.Sync())
		evictDatabase(t, internalOf(database))
		var group sync.WaitGroup
		failures := make([]error, 24)
		for worker := range failures {
			group.Go(func() {
				target := make([]testTick, 40+worker)
				first := worker * len(keys) / len(failures)
				for key, at := keys[first], first; ; {
					count, err := database.Read(key, MakeSlice(target))
					if err != nil {
						failures[worker] = err
						return
					} else if count == 0 {
						break
					} else if !slices.Equal(expected[at:at+count], target[:count]) {
						failures[worker] = fmt.Errorf("%v: records from %v differ", compression, key)
						return
					}
					at += count
					key = target[count-1].Time.Microsecond() + 1
				}
			})
		}
		group.Wait()
		for _, err := range failures {
			require.NoError(t, err)
		}
		engine := internalOf(database)
		engine.cache.Lock()
		for index := range engine.files {
			require.Zero(t, engine.files[index].readers, compression)
		}
		require.Empty(t, engine.loading, compression)
		engine.cache.Unlock()
		require.LessOrEqual(t, loadedFiles(engine), 2, compression)
		freeFunc()
	}
}
