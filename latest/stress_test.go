package latest

import (
	"flag"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/require"
)

type stressRecord struct {
	Key        uint64
	Generation uint64
	Sum        uint64
}

type stressWorker struct {
	batch      Batch
	id         uint64
	workers    uint64
	random     *rand.Rand
	engine     *database
	model      map[uint64]stressRecord
	keys       []uint64
	generation uint64
	limit      int
	fileSize   int
	stats      map[string]int
}

type stressState struct {
	batch      Batch
	t          *testing.T
	random     *rand.Rand
	path       string
	engine     *database
	model      map[uint64]stressRecord
	keys       []uint64
	generation uint64
	fileSize   int
	failure    atomic.Pointer[error]
	stop       chan struct{}
	readers    sync.WaitGroup
	stats      map[string]int
	upper      atomic.Uint64
}

const (
	stressLimit   = 20000
	stressReaders = 4
	stressWorkers = 8
)

var stressFlags = struct {
	duration *time.Duration
	dir      *string
	seed     *uint64
}{
	duration: flag.Duration("stress.duration", 2*time.Second, "series stress test duration"),
	dir:      flag.String("stress.dir", "/dev/shm", "series stress test directory (tmpfs)"),
	seed:     flag.Uint64("stress.seed", 0, "series stress test seed (0 is random)"),
}

func makeStressRecord(key, generation uint64) stressRecord {
	return stressRecord{Key: key, Generation: generation, Sum: stressSum(key, generation)}
}

func stressSum(key, generation uint64) uint64 {
	return (key*0x9e3779b97f4a7c15 ^ generation) * 0xbf58476d1ce4e5b9
}

func TestStress_Random(t *testing.T) {
	t.Parallel()
	seed := *stressFlags.seed
	if seed == 0 {
		seed = rand.Uint64()
	}
	dir := *stressFlags.dir
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		dir = t.TempDir()
	}
	path, err := os.MkdirTemp(dir, "series-stress-")
	require.NoError(t, err)
	defer os.RemoveAll(path)
	t.Logf("seed %v, directory '%v', duration %v", seed, path, *stressFlags.duration)
	state := &stressState{t: t, random: rand.New(rand.NewPCG(seed, seed^0x5eed)), path: path,
		stats: map[string]int{}}
	defer state.close()
	state.create()
	for deadline := time.Now().Add(*stressFlags.duration); time.Now().Before(deadline); {
		state.step()
	}
	state.verify()
	t.Logf("stats %v, records %v, files %v", state.stats, len(state.keys),
		state.files())
}

func TestStressMT_Random(t *testing.T) {
	t.Parallel()
	seed := *stressFlags.seed
	if seed == 0 {
		seed = rand.Uint64()
	}
	dir := *stressFlags.dir
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		dir = t.TempDir()
	}
	path, err := os.MkdirTemp(dir, "series-stress-mt-")
	require.NoError(t, err)
	defer os.RemoveAll(path)
	t.Logf("seed %v, directory '%v', duration %v, workers %v", seed, path,
		*stressFlags.duration, stressWorkers)
	state := &stressState{t: t, random: rand.New(rand.NewPCG(seed, seed^0x5eed)), path: path,
		stats: map[string]int{}}
	defer state.close()
	state.create()
	for deadline := time.Now().Add(*stressFlags.duration); time.Now().Before(deadline); {
		state.round(time.Duration(50+state.random.IntN(1000)) * time.Millisecond)
		state.verify()
		if choice := state.random.IntN(10); choice < 3 {
			state.reopen()
		} else if choice < 4 || len(state.keys) > stressLimit {
			state.create()
		}
	}
	state.verify()
	t.Logf("stats %v, records %v, files %v", state.stats, len(state.keys),
		state.files())
}

func (self *stressState) append() {
	last := uint64(0)
	if length := len(self.keys); length != 0 {
		last = self.keys[length-1]
	}
	count := 1 + self.random.IntN(3*self.fileSize)
	keys := make([]uint64, count)
	for index := range keys {
		last += 1 + self.random.Uint64N(5)
		keys[index] = last
	}
	self.write(keys)
}

func (self *stressState) checkFailure() {
	if failure := self.failure.Load(); failure != nil {
		require.NoError(self.t, *failure)
	}
}

func (self *stressState) close() {
	self.stopReaders()
	if self.batch != nil {
		require.NoError(self.t, self.batch.Flush())
		self.batch.Free()
		self.batch = nil
	}
	if self.engine != nil {
		self.engine.Free()
		self.engine = nil
	}
}

func (self *stressState) crash() {
	if self.engine.journal == nil {
		self.reopen()
		return
	}
	self.stopReaders()
	self.flush()
	self.batch.Free()
	self.batch = nil
	crashDatabase(self.engine)
	self.engine = nil
	path := fmt.Sprintf("%v/%v", self.path, self.stats["create"]-1)
	self.open(path, ModeReadWrite, self.packing(Config{}))
	self.verify()
	self.stats["crash"]++
}

func (self *stressState) create() {
	self.close()
	if count := self.stats["create"]; count != 0 {
		require.NoError(self.t, os.RemoveAll(fmt.Sprintf("%v/%v", self.path, count-1)))
	}
	self.fileSize = 1 + self.random.IntN(32)
	path := fmt.Sprintf("%v/%v", self.path, self.stats["create"])
	self.open(path, modeNew, self.packing(Config{FileSize: self.fileSize *
		int(unsafe.Sizeof(stressRecord{}))}))
	self.model, self.keys = map[uint64]stressRecord{}, nil
	self.stats["create"]++
}

func (self *stressState) files() int {
	self.engine.locker.RLock()
	defer self.engine.locker.RUnlock()
	return len(self.engine.files)
}

func (self *stressState) insert() {
	count, limit := 1+self.random.IntN(2*self.fileSize+1), uint64(16)
	if length := len(self.keys); length != 0 {
		limit = self.keys[length-1] + uint64(self.fileSize)
	}
	keys := make([]uint64, count)
	for index := range keys {
		keys[index] = 1 + self.random.Uint64N(limit)
	}
	slices.Sort(keys)
	self.write(slices.Compact(keys))
}

func (self *stressState) packing(config Config) Config {
	config.Compression = []string{CompressionNone, CompressionZstd, CompressionS2}[self.random.IntN(3)]
	self.stats[config.Compression]++
	config.Journal = []string{JournalNone, JournalSync}[self.random.IntN(2)]
	self.stats["journal-"+config.Journal]++
	config.JournalSize = (1 + self.random.IntN(8*self.fileSize)) * int(unsafe.Sizeof(stressRecord{}))
	config.CacheFiles = 1 + self.random.IntN(6)
	config.Prefetch = self.random.IntN(5) - 1
	config.CompressionDelay = time.Duration(1+self.random.IntN(20)) * time.Millisecond
	return config
}

func (self *stressState) open(path string, mode Mode, config Config) {
	engine := &database{}
	config.RecordSize = int(unsafe.Sizeof(stressRecord{}))
	require.NoError(self.t, engine.internalNew(path, mode, config))
	self.engine = engine
	if engine.writable() {
		engine.config.BatchSize = (1 + self.random.IntN(3*self.fileSize)) * engine.config.RecordSize
		engine.config.BatchCount = self.random.IntN(2 * self.fileSize)
		engine.config.BatchTimeout = time.Duration(1+self.random.IntN(20)) * time.Millisecond
		batch, _, err := engine.NewBatch()
		require.NoError(self.t, err)
		self.batch = batch
		engine.startCompactor(time.Duration(1+self.random.IntN(20)) * time.Millisecond)
	}
	require.NoError(self.t, engine.Check())
	self.startReaders()
}

func (self *stressState) overwrite() {
	if len(self.keys) == 0 {
		return
	}
	count := 1 + self.random.IntN(min(len(self.keys), 2*self.fileSize))
	keys := make([]uint64, count)
	for index := range keys {
		keys[index] = self.keys[self.random.IntN(len(self.keys))]
	}
	slices.Sort(keys)
	self.write(slices.Compact(keys))
}

func (self *stressState) flush() {
	if self.batch != nil {
		require.NoError(self.t, self.batch.Flush())
	}
}

func (self *stressState) read() {
	self.flush()
	if len(self.keys) == 0 {
		return
	}
	key := self.keys[self.random.IntN(len(self.keys))] - uint64(self.random.IntN(2))
	target := make([]stressRecord, 1+self.random.IntN(4*self.fileSize))
	count, err := self.engine.Read(key, MakeSlice(target))
	require.NoError(self.t, err)
	position, _ := slices.BinarySearch(self.keys, key)
	expected := self.keys[position:min(position+len(target), len(self.keys))]
	require.Equal(self.t, len(expected), count)
	for index, key := range expected {
		require.Equal(self.t, self.model[key], target[index])
	}
}

func (self *stressState) reader(engine *database, seed uint64, stop <-chan struct{}) {
	random := rand.New(rand.NewPCG(seed, seed))
	target := make([]stressRecord, 64)
	for {
		select {
		case <-stop:
			return
		default:
		}
		limit := 1 + random.IntN(len(target))
		count, err := engine.Read(random.Uint64N(self.upper.Load()+2), MakeSlice(target[:limit]))
		if err == nil {
			err = validateRecords(target[:count])
		}
		if err != nil {
			self.failure.CompareAndSwap(nil, &err)
			return
		}
	}
}

func (self *stressState) reopen() {
	self.close()
	path := fmt.Sprintf("%v/%v", self.path, self.stats["create"]-1)
	if self.random.IntN(3) == 0 {
		self.open(path, ModeReadOnly, Config{})
		self.verify()
		self.close()
		self.stats["reader"]++
	}
	self.open(path, ModeReadWrite, self.packing(Config{}))
	self.stats["reopen"]++
}

func (self *stressState) startReaders() {
	self.stop = make(chan struct{})
	for range stressReaders {
		engine, seed, stop := self.engine, self.random.Uint64(), self.stop
		self.readers.Go(func() { self.reader(engine, seed, stop) })
	}
}

func (self *stressState) round(duration time.Duration) {
	workers := make([]*stressWorker, stressWorkers)
	for index := range workers {
		seed := self.random.Uint64()
		workers[index] = &stressWorker{id: uint64(index), workers: stressWorkers,
			random: rand.New(rand.NewPCG(seed, seed)), engine: self.engine,
			model: map[uint64]stressRecord{}, generation: self.generation,
			limit: stressLimit / stressWorkers, fileSize: self.fileSize, stats: map[string]int{}}
	}
	for _, key := range self.keys {
		worker := workers[key%stressWorkers]
		worker.keys = append(worker.keys, key)
		worker.model[key] = self.model[key]
	}
	stop := make(chan struct{})
	failures := make(chan error, stressWorkers+2)
	var group sync.WaitGroup
	for _, worker := range workers {
		group.Go(func() { failures <- worker.run(stop) })
	}
	group.Go(func() { failures <- self.maintain(stop) })
	time.Sleep(duration)
	close(stop)
	group.Wait()
	close(failures)
	for failure := range failures {
		require.NoError(self.t, failure)
	}
	self.checkFailure()
	self.keys = self.keys[:0]
	for _, worker := range workers {
		self.keys = append(self.keys, worker.keys...)
		maps.Copy(self.model, worker.model)
		self.generation = max(self.generation, worker.generation)
		for name, count := range worker.stats {
			self.stats[name] += count
		}
	}
	slices.Sort(self.keys)
	if length := len(self.keys); length != 0 {
		self.upper.Store(self.keys[length-1])
	}
	self.stats["round"]++
}

func (self *stressState) maintain(stop <-chan struct{}) error {
	for {
		select {
		case <-stop:
			return nil
		case <-time.After(time.Duration(self.random.IntN(5)) * time.Millisecond):
		}
		if err := self.engine.Compact(); err != nil {
			return fmt.Errorf("failed to compact: %w", err)
		} else if err = self.engine.Check(); err != nil {
			return fmt.Errorf("failed to check: %w", err)
		}
		self.stats["maintain"]++
	}
}

func (self *stressState) step() {
	self.checkFailure()
	switch choice := self.random.IntN(100); {
	case choice < 30:
		self.append()
		self.stats["append"]++
	case choice < 55:
		self.insert()
		self.stats["insert"]++
	case choice < 65:
		self.overwrite()
		self.stats["overwrite"]++
	case choice < 85:
		self.read()
		self.stats["read"]++
	case choice < 89:
		self.flush()
		require.NoError(self.t, self.engine.Compact())
		self.stats["compact"]++
	case choice < 93:
		time.Sleep(25 * time.Millisecond)
		self.stats["idle"]++
	case choice < 97:
		self.verify()
		self.stats["verify"]++
	case choice < 98:
		self.reopen()
	case choice < 99:
		self.crash()
	default:
		self.create()
	}
	if len(self.keys) > stressLimit {
		self.create()
	}
}

func (self *stressState) stopReaders() {
	if self.stop != nil {
		close(self.stop)
		self.readers.Wait()
		self.stop = nil
	}
}

func (self *stressState) verify() {
	self.flush()
	require.NoError(self.t, self.engine.Check())
	target := make([]stressRecord, len(self.keys)+1)
	count, err := self.engine.Read(0, MakeSlice(target))
	require.NoError(self.t, err)
	require.Equal(self.t, len(self.keys), count)
	for index, key := range self.keys {
		require.Equal(self.t, self.model[key], target[index])
	}
}

func (self *stressState) write(keys []uint64) {
	self.generation++
	source := make([]stressRecord, len(keys))
	for index, key := range keys {
		source[index] = makeStressRecord(key, self.generation)
		if _, ok := self.model[key]; !ok {
			self.keys = append(self.keys, key)
		}
		self.model[key] = source[index]
	}
	slices.Sort(self.keys)
	if self.batch != nil && self.random.IntN(2) == 0 {
		require.NoError(self.t, self.engine.WriteBatch(self.batch, MakeSlice(source)))
		self.stats["batch"]++
	} else {
		self.flush()
		require.NoError(self.t, self.engine.Write(MakeSlice(source)))
	}
	self.upper.Store(self.keys[len(self.keys)-1])
	if self.random.IntN(8) == 0 {
		require.NoError(self.t, self.engine.Check())
	}
}

func (self *stressWorker) append() error {
	last := self.workers + self.id
	if length := len(self.keys); length != 0 {
		last = self.keys[length-1]
	}
	keys := make([]uint64, 1+self.random.IntN(3*self.fileSize))
	for index := range keys {
		last += self.workers * (1 + self.random.Uint64N(3))
		keys[index] = last
	}
	return self.write(keys)
}

func (self *stressWorker) insert() error {
	limit := uint64(16) * self.workers
	if length := len(self.keys); length != 0 {
		limit = self.keys[length-1] + uint64(self.fileSize)*self.workers
	}
	keys := make([]uint64, 1+self.random.IntN(2*self.fileSize+1))
	for index := range keys {
		key := self.workers + self.random.Uint64N(limit)
		keys[index] = key - key%self.workers + self.id
	}
	slices.Sort(keys)
	return self.write(slices.Compact(keys))
}

func (self *stressWorker) overwrite() error {
	if len(self.keys) == 0 {
		return nil
	}
	keys := make([]uint64, 1+self.random.IntN(min(len(self.keys), 2*self.fileSize)))
	for index := range keys {
		keys[index] = self.keys[self.random.IntN(len(self.keys))]
	}
	slices.Sort(keys)
	return self.write(slices.Compact(keys))
}

func (self *stressWorker) read() error {
	if err := self.batch.Flush(); err != nil {
		return fmt.Errorf("failed to flush batch: %w", err)
	} else if len(self.keys) == 0 {
		return nil
	}
	key := self.keys[self.random.IntN(len(self.keys))] - uint64(self.random.IntN(2))
	target := make([]stressRecord, 1+self.random.IntN(4*self.fileSize*int(self.workers)))
	count, err := self.engine.Read(key, MakeSlice(target))
	if err != nil {
		return fmt.Errorf("failed to read from '%v': %w", key, err)
	} else if err = validateRecords(target[:count]); err != nil {
		return fmt.Errorf("failed to validate records from '%v': %w", key, err)
	} else if count != 0 && target[0].Key < key {
		return fmt.Errorf("first key '%v' is less than '%v'", target[0].Key, key)
	}
	position, _ := slices.BinarySearch(self.keys, key)
	limit := len(self.keys)
	if count == len(target) {
		limit, _ = slices.BinarySearch(self.keys, target[count-1].Key+1)
	}
	expected := self.keys[position:limit]
	offset := 0
	for _, record := range target[:count] {
		if record.Key%self.workers != self.id {
			continue
		} else if offset == len(expected) || record.Key != expected[offset] {
			return fmt.Errorf("unexpected key '%v' read from '%v'", record.Key, key)
		} else if record != self.model[record.Key] {
			return fmt.Errorf("record '%v' does not match model", record.Key)
		}
		offset++
	}
	if offset != len(expected) {
		return fmt.Errorf("read %v of %v own records from '%v'", offset, len(expected), key)
	}
	return nil
}

func (self *stressWorker) run(stop <-chan struct{}) error {
	batch, freeFunc, err := self.engine.NewBatch()
	defer freeFunc()
	if err != nil {
		return fmt.Errorf("failed to create batch: %w", err)
	}
	self.batch = batch
	for {
		select {
		case <-stop:
			if err := batch.Flush(); err != nil {
				return fmt.Errorf("failed to flush batch: %w", err)
			}
			return nil
		default:
		}
		var err error
		switch choice := self.random.IntN(100); {
		case choice < 30 && len(self.keys) < self.limit:
			err = self.append()
			self.stats["append"]++
		case choice < 55 && len(self.keys) < self.limit:
			err = self.insert()
			self.stats["insert"]++
		case choice < 70:
			err = self.overwrite()
			self.stats["overwrite"]++
		default:
			err = self.read()
			self.stats["read"]++
		}
		if err != nil {
			return fmt.Errorf("worker %v failed: %w", self.id, err)
		}
	}
}

func (self *stressWorker) write(keys []uint64) error {
	self.generation += self.workers
	source := make([]stressRecord, len(keys))
	for index, key := range keys {
		source[index] = makeStressRecord(key, self.generation+self.id)
	}
	if self.random.IntN(2) == 0 {
		if err := self.engine.WriteBatch(self.batch, MakeSlice(source)); err != nil {
			return fmt.Errorf("failed to write %v records to batch: %w", len(keys), err)
		}
		self.stats["batch"]++
	} else if err := self.batch.Flush(); err != nil {
		return fmt.Errorf("failed to flush batch: %w", err)
	} else if err = self.engine.Write(MakeSlice(source)); err != nil {
		return fmt.Errorf("failed to write %v records: %w", len(keys), err)
	}
	for index, key := range keys {
		if _, ok := self.model[key]; !ok {
			self.keys = append(self.keys, key)
		}
		self.model[key] = source[index]
	}
	slices.Sort(self.keys)
	return nil
}

func validateRecords(records []stressRecord) error {
	for index, record := range records {
		if record.Sum != stressSum(record.Key, record.Generation) {
			return fmt.Errorf("record %v key '%v' has invalid sum", index, record.Key)
		} else if index != 0 && record.Key <= records[index-1].Key {
			return fmt.Errorf("record %v key '%v' is not greater than '%v'", index, record.Key,
				records[index-1].Key)
		}
	}
	return nil
}
