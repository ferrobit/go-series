package latest

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/BurntSushi/toml"
	"github.com/ferrobit/go-series/internal/misa77"
)

type database struct {
	locker       sync.RWMutex
	compactor    sync.Mutex
	cache        sync.Mutex
	packer       *packer
	journal      *journal
	path         string
	uuid         UUID
	dataType     [TypeSize]byte
	log          Logger
	mode         Mode
	config       Config
	files        []dataFile
	lock         *os.File
	merged       []byte
	changes      uint64
	kick         chan struct{}
	done         chan struct{}
	group        sync.WaitGroup
	recovering   bool
	prefetched   atomic.Uint64
	prefetchers  sync.WaitGroup
	loading      []uint64
	loaded       *sync.Cond
	statusLocker sync.Mutex
	statusTask   *statusTask
	statusHalt   chan struct{}
	statusGroup  sync.WaitGroup
	storers      sync.WaitGroup
	storeLocker  sync.Mutex
	stored       *sync.Cond
}

type dataFile struct {
	name     uint64
	magic    uint64
	offset   int
	count    int
	ready    uint32 // NOTE: Set atomically once the file is opened.
	dirty    bool
	packed   bool
	touched  bool
	used     uint64
	readers  int // NOTE: Readers copying from data: the cache keeps the file (pinFile).
	data     []byte
	freeFunc FreeFunc
	store    *storeJob
}

const (
	// CompactDelay is the wait of the background merge of half-empty data files.
	CompactDelay = 5 * time.Second
	// CountOffset is the offset of the record count in the header of a data file.
	CountOffset = KeySize
	// CurrentVersion is the format of this engine and of new databases.
	CurrentVersion = 6
	// DefaultTimeout is the default Config.BatchTimeout.
	DefaultTimeout = time.Second
	// DefaultFileSize is the default size of a data file, 2 MiB.
	DefaultFileSize = 2 << 20
	// FilterOffset is the offset of the filter in the header of a data file.
	FilterOffset = UUIDOffset + UUIDSize
	// HeadKey is the reserved key that fills the head of a data file before its records.
	HeadKey = ^uint64(0) // NOTE: Fills a file head before live records.
	// HeaderMagic starts the header of a raw (unpacked) data file.
	HeaderMagic = uint64(0x3172657378626f6d) // NOTE: Bytes "mobxser1" on little-endian.
	// HeaderSize is the size of the header of a data file, 56 bytes.
	HeaderSize = TypeOffset + TypeSize // NOTE: Magic, count, UUID, filter, data type.
	// KeySize is the size of a key, the first field of every record.
	KeySize = int(unsafe.Sizeof(uint64(0)))
	// LegacyName is the name of the configuration file of formats before version 4.
	LegacyName = "sequence.toml" // NOTE: Config of the format before version 4.
	// LockAttempts is how many times New tries to take the lock file.
	LockAttempts = 3
	// LockName is the name of the lock file of the owner of a database.
	LockName = "series.lock"
	// NameLength is the length of the name of a data file: its first key in decimal digits.
	NameLength = 20
	// MergeSuffix ends the name of a data file while it is merged.
	MergeSuffix = ".merge" + TempSuffix
	// TempSuffix ends the name of a file while it is written.
	TempSuffix = ".tmp"
	// TypeOffset is the offset of the data type in the header of a data file.
	TypeOffset = FilterOffset + KeySize
	// TypeSize is the size of the data type in the header, the longest Config.Type in bytes.
	TypeSize = 16
	// UUIDOffset is the offset of the database UUID in the header of a data file.
	UUIDOffset = 2 * KeySize
)

var _ Database = &database{}

// New creates or opens the database in the folder path in the format of this engine. mode is
// ModeReadOnly, ModeWriteOnly or ModeReadWrite, optionally with ModeCreate, ModeExclusive and
// ModeTruncate; on create config needs RecordSize. New takes an exclusive lock on the folder. Call
// the returned FreeFunc to close the database; it is never nil, so it may be deferred before the
// error check.
func New(path string, mode Mode, config Config) (Database, FreeFunc, error) {
	result := &database{}
	if err := result.report(result.internalNew(path, mode, config)); err != nil {
		return nil, NilFreeFunc, fmt.Errorf("series.New failed: %w", err)
	} else if result.writable() {
		result.startCompactor(CompactDelay)
	}
	return result, result.Free, nil
}

func makeFileName(key uint64) string {
	return fmt.Sprintf("%0*d", NameLength, key)
}

func parseFileName(name string) (uint64, bool) {
	if len(name) != NameLength {
		return 0, false
	} else if key, err := strconv.ParseUint(name, 10, 64); err == nil {
		return key, true
	} else {
		return 0, false
	}
}

func sameFile(file *os.File, path string) (bool, error) {
	if opened, err := file.Stat(); err != nil {
		return false, fmt.Errorf("failed to stat lock file: %w", err)
	} else if current, err := os.Stat(path); errors.Is(err, fs.ErrNotExist) {
		return false, nil
	} else if err != nil {
		return false, fmt.Errorf("failed to stat '%v': %w", path, err)
	} else {
		return os.SameFile(opened, current), nil
	}
}

func applyCompression(target *Config, source Config) error {
	if source.Compression != "" {
		target.Compression = source.Compression
	} else if target.Compression == "" {
		target.Compression = CompressionNone
	}
	if source.CompressionLevel != "" {
		target.CompressionLevel = source.CompressionLevel
	}
	if source.CompressionDelay > 0 {
		target.CompressionDelay = source.CompressionDelay
	} else if target.CompressionDelay <= 0 {
		target.CompressionDelay = DefaultCompressionDelay
	}
	if source.CacheFiles > 0 {
		target.CacheFiles = source.CacheFiles
	} else if target.CacheFiles <= 0 {
		target.CacheFiles = DefaultCacheFiles
	}
	if target.Compression == CompressionDefault {
		target.Compression = DefaultCompression()
	}
	if target.CompressionLevel == "" {
		target.CompressionLevel = DefaultLevel(target.Compression)
	}
	if target.Compression == CompressionS2 && target.CompressionLevel == LevelDefault {
		// NOTE: The default of S2 is its fastest level, older configs may name it so.
		target.CompressionLevel = LevelFastest
	}
	if !slices.Contains(Compressions(), target.Compression) {
		return fmt.Errorf("unsupported compression '%v'", target.Compression)
	} else if !misa77.Available && (target.Compression == CompressionMisa77 ||
		target.Compression == CompressionMisa77EC) {
		return fmt.Errorf("compression '%v' needs cgo", target.Compression)
	} else if err := checkLevel(target.Compression, target.CompressionLevel); err != nil {
		return fmt.Errorf("failed to check compression level: %w", err)
	}
	return nil
}

func applyJournal(target *Config, source Config) error {
	if source.Journal != "" {
		target.Journal = source.Journal
	} else if target.Journal == "" {
		target.Journal = JournalNone
	}
	if source.JournalSize > 0 {
		target.JournalSize = source.JournalSize
	} else if target.JournalSize <= 0 {
		target.JournalSize = DefaultJournalSize
	}
	if target.Journal != JournalNone && target.Journal != JournalSync {
		return fmt.Errorf("unsupported journal mode '%v'", target.Journal)
	}
	return nil
}

func writeFile(path string, durable bool, chunks ...[]byte) error {
	temp := path + TempSuffix
	if err := writeChunks(temp, durable, chunks); err != nil {
		return fmt.Errorf("failed to write file '%v': %w", temp, err)
	} else if err = os.Rename(temp, path); err != nil {
		return fmt.Errorf("failed to rename file '%v': %w", temp, err)
	}
	return nil
}

func writeChunks(path string, durable bool, chunks [][]byte) error {
	handle, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("failed to create file: %w", err)
	}
	defer handle.Close()
	for index, chunk := range chunks {
		if _, err = handle.Write(chunk); err != nil {
			return fmt.Errorf("failed to write chunk %v: %w", index, err)
		}
	}
	if durable {
		if err = syncFile(handle); err != nil {
			return fmt.Errorf("failed to sync file: %w", err)
		}
	}
	if err = handle.Close(); err != nil {
		return fmt.Errorf("failed to close file: %w", err)
	}
	return nil
}

func (self *database) Config() Config {
	return self.config
}

func (self *database) Free() {
	self.stopStatus()
	self.stopCompactor()
	self.lockWrite()
	defer self.locker.Unlock()
	if self.writable() && self.journal != nil {
		// NOTE: Free cannot return errors, it logs them; call Sync before Free to check them.
		_ = self.report(self.checkpoint())
	} else if self.writable() {
		_ = self.report(self.flushFiles())
	}
	self.closeJournal()
	for index := range self.files {
		self.releaseFile(&self.files[index])
	}
	self.storers.Wait()
	self.files = nil
	pool.leave(self)
	self.unlockDatabase()
}

func (self *database) capacity() int {
	return self.config.FileSize / self.config.RecordSize
}

func (self *database) checkAccess(denied Mode) error {
	if self.mode&ModeAccess != denied {
		return nil
	} else if denied == ModeReadOnly {
		return errors.New("database is opened read-only")
	} else {
		return errors.New("database is opened write-only")
	}
}

func (self *database) createConfig(configPath string, config Config) error {
	config.Version, config.FileSize = CurrentVersion, max(config.FileSize, 0)
	if config.FileSize == 0 {
		config.FileSize = DefaultFileSize
	}
	if config.RecordSize < KeySize {
		return fmt.Errorf("record size is less than key size (%v)", config.RecordSize)
	} else if config.FileSize < config.RecordSize {
		return fmt.Errorf("file size is less than record size (%v)", config.FileSize)
	} else if err := checkType(config.Type); err != nil {
		return fmt.Errorf("failed to check data type: %w", err)
	} else if err = checkFilter(config.Filter, config.RecordSize); err != nil {
		return fmt.Errorf("failed to check filter: %w", err)
	}
	config.BatchSize, config.BatchCount, config.BatchTimeout = max(config.BatchSize, 0),
		max(config.BatchCount, 0), max(config.BatchTimeout, 0)
	if config.BatchSize == 0 {
		config.BatchSize = config.FileSize
	}
	if config.BatchTimeout == 0 {
		config.BatchTimeout = DefaultTimeout
	}
	if config.Compression == "" {
		config.Compression = CompressionDefault
	}
	if err := applyCompression(&config, Config{}); err != nil {
		return fmt.Errorf("failed to apply compression config: %w", err)
	} else if err = applyJournal(&config, Config{}); err != nil {
		return fmt.Errorf("failed to apply journal config: %w", err)
	}
	config.Prefetch = prefetchFiles(config.Prefetch, config)
	if config.UUID == "" {
		if uuid, err := NewUUID(); err != nil {
			return fmt.Errorf("failed to make database UUID: %w", err)
		} else {
			config.UUID = uuid.String()
		}
	}
	uuid, err := ParseUUID(config.UUID)
	if err != nil {
		return fmt.Errorf("failed to parse database UUID: %w", err)
	}
	file, err := os.OpenFile(configPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return fmt.Errorf("failed to create config '%v': %w", configPath, err)
	}
	defer file.Close()
	if err = toml.NewEncoder(file).Encode(config); err != nil {
		return fmt.Errorf("failed to write config '%v': %w", configPath, err)
	} else if err = file.Close(); err != nil {
		return fmt.Errorf("failed to close config '%v': %w", configPath, err)
	}
	self.config, self.uuid, self.dataType = config, uuid, makeDataType(config.Type)
	return nil
}

func (self *database) cutFile(index int, limit uint64) error {
	file, recordSize := &self.files[index], self.config.RecordSize
	if file.count == 0 {
		return nil
	} else if err := self.settleFile(file); err != nil {
		return fmt.Errorf("failed to finish storing data file: %w", err)
	} else if err = self.loadFile(file); err != nil {
		return fmt.Errorf("failed to load data file: %w", err)
	} else if self.lastKey(file) < limit {
		return nil
	}
	position := self.searchRecord(self.records(file), file.count, limit)
	clear(file.data[file.offset+position*recordSize : file.offset+file.count*recordSize])
	file.count, file.dirty, file.touched = position, true, true
	self.writeCount(file)
	return nil
}

func (self *database) dataPath(name uint64) string {
	return filepath.Join(self.path, makeFileName(name))
}

func (self *database) dropFile(file *dataFile) error {
	self.releaseFile(file)
	if !self.writable() {
		return nil
	} else if err := os.Remove(self.dataPath(file.name)); err != nil {
		return fmt.Errorf("failed to remove data file '%v': %w", self.dataPath(file.name), err)
	}
	return nil
}

func (self *database) internalNew(path string, mode Mode, config Config) error {
	self.loaded, self.path, self.log = sync.NewCond(&self.cache), path, config.Log
	self.stored = sync.NewCond(&self.storeLocker)
	self.statusHalt = make(chan struct{})
	if self.log == nil {
		self.log = NilLogger{}
	}
	// NOTE: Record size 0 on open takes the stored one; creation requires an explicit size.
	if mode&^(ModeAccess|ModeCreate|ModeExclusive|ModeTruncate) != 0 {
		return fmt.Errorf("unsupported mode (%#x)", mode)
	} else if access := mode & ModeAccess; access == ModeAccess {
		return fmt.Errorf("invalid access mode (%#x)", access)
	} else if access == ModeReadOnly && mode&(ModeCreate|ModeTruncate) != 0 {
		return errors.New("read-only database cannot be created or truncated")
	} else if mode&ModeExclusive != 0 && mode&ModeCreate == 0 {
		return errors.New("exclusive mode requires create mode")
	}
	self.path, self.mode = path, mode
	configPath := filepath.Join(path, ConfigName)
	_, err := os.Stat(configPath)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("failed to stat config '%v': %w", configPath, err)
	}
	exists := err == nil
	if exists && mode&ModeExclusive != 0 {
		return fmt.Errorf("database '%v' already exists: %w", path, os.ErrExist)
	} else if _, err = os.Stat(filepath.Join(path, LegacyName)); err == nil && !exists {
		return fmt.Errorf("database '%v' has the old format ('%v'), remove it and import again",
			path, LegacyName)
	} else if !exists && mode&ModeCreate == 0 {
		return fmt.Errorf("database '%v' does not exist: %w", path, os.ErrNotExist)
	} else if err = os.MkdirAll(path, 0o755); err != nil {
		return fmt.Errorf("failed to create directory '%v': %w", path, err)
	} else if err = self.lockDatabase(); err != nil {
		return fmt.Errorf("failed to lock database '%v': %w", path, err)
	}
	dispose := true
	defer func() {
		if dispose {
			self.Free()
		}
	}()
	if !exists {
		err = self.createConfig(configPath, config)
	} else if err = self.readConfig(configPath, config); err == nil && mode&ModeTruncate != 0 {
		err = self.truncate()
	}
	if err != nil {
		return fmt.Errorf("failed to prepare database '%v': %w", path, err)
	}
	pool.join(self)
	var pending []byte
	if err = self.signLock(); err != nil {
		return fmt.Errorf("failed to sign lock file: %w", err)
	} else if pending, err = self.pendingJournal(); err != nil {
		return fmt.Errorf("failed to check journal: %w", err)
	} else if len(pending) != 0 && !self.writable() {
		return errors.New("journal is not empty, open the database for writing to recover it")
	}
	self.recovering = len(pending) != 0
	if err = self.scan(); err != nil {
		return fmt.Errorf("failed to scan directory '%v': %w", path, err)
	} else if err = self.recoverJournal(pending); err != nil {
		return fmt.Errorf("failed to recover journal: %w", err)
	}
	dispose = false
	self.log.Debug("database '%v': opened, UUID '%v', %v data files", path, self.uuid,
		len(self.files))
	return nil
}

func (self *database) lastKey(file *dataFile) uint64 {
	return self.recordKey(self.records(file), file.count-1)
}

func (self *database) lockDatabase() error {
	path := filepath.Join(self.path, LockName)
	for range LockAttempts {
		file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
		if err != nil {
			return fmt.Errorf("failed to open lock file '%v': %w", path, err)
		} else if err = lockFile(file); err != nil {
			_ = file.Close()
			return fmt.Errorf("database is locked by another owner: %w", err)
		} else if same, err := sameFile(file, path); err != nil {
			_ = file.Close()
			return fmt.Errorf("failed to check lock file '%v': %w", path, err)
		} else if same {
			self.lock = file
			return nil
		}
		_ = file.Close()
	}
	return fmt.Errorf("lock file '%v' keeps changing", path)
}

func (self *database) locateRecords(file *dataFile) {
	recordSize, capacity := self.config.RecordSize, self.capacity()
	first := self.searchHead(file.data[HeaderSize:], capacity)
	file.offset = HeaderSize + first*recordSize
	if !self.recovering {
		file.count = self.searchEnd(file.data[file.offset:], capacity-first)
	} else {
		// NOTE: Pages written after the last checkpoint may be lost; the journal restores them.
		file.count = self.scanEnd(file.data[file.offset:], capacity-first)
		clear(file.data[file.offset+file.count*recordSize : HeaderSize+capacity*recordSize])
	}
	// NOTE: The records are the truth, a crash may leave a stale count in the header.
	self.writeCount(file)
}

func (self *database) openFile(file *dataFile) error {
	path := self.dataPath(file.name)
	flags, writable := os.O_RDONLY, self.writable()
	if writable {
		flags = os.O_RDWR
	}
	handle, err := os.OpenFile(path, flags, 0)
	if err != nil {
		return fmt.Errorf("failed to open data file '%v': %w", path, err)
	}
	defer handle.Close()
	var header [HeaderSize]byte
	info, err := handle.Stat()
	if err != nil {
		return fmt.Errorf("failed to stat data file '%v': %w", path, err)
	} else if info.Size() < int64(HeaderSize) && writable {
		// NOTE: A file created right before a crash may still be empty.
		return self.initFile(file, handle)
	} else if info.Size() < int64(HeaderSize) {
		file.offset, file.count, file.data = 0, 0, nil
		return nil
	} else if _, err = handle.ReadAt(header[:], 0); err != nil {
		return fmt.Errorf("failed to read header of data file '%v': %w", path, err)
	}
	switch magic, count := binary.NativeEndian.Uint64(header[:]),
		binary.NativeEndian.Uint64(header[CountOffset:]); {
	case magic != 0 && !bytes.Equal(header[UUIDOffset:FilterOffset], self.uuid[:]):
		return self.replaceForeign(file, handle, UUID(header[UUIDOffset:FilterOffset]))
	case magic != 0 && !bytes.Equal(header[TypeOffset:], self.dataType[:]):
		return fmt.Errorf("data file '%v' has data type '%v', expected '%v'", path,
			typeName(header[TypeOffset:]), self.config.Type)
	case packedMagic(magic):
		if count > uint64(self.capacity()) {
			return fmt.Errorf("invalid record count (%v) of data file '%v'", count, path)
		} else if err = checkFilter(int(binary.NativeEndian.Uint64(header[FilterOffset:])),
			self.config.RecordSize); err != nil {
			return fmt.Errorf("failed to check filter of data file '%v': %w", path, err)
		}
		file.packed, file.magic, file.offset = true, magic, HeaderSize
		file.count, file.data = int(count), nil
		return nil
	case magic == HeaderMagic || magic == 0:
		if err = self.mapRaw(file, handle, info.Size()); err != nil {
			return fmt.Errorf("failed to map data file '%v': %w", path, err)
		}
		return nil
	default:
		return fmt.Errorf("invalid header magic (%#x) of data file '%v'", magic, path)
	}
}

func (self *database) openLazy(file *dataFile) error {
	if atomic.LoadUint32(&file.ready) != 0 {
		return nil
	}
	self.cache.Lock()
	defer self.cache.Unlock()
	if atomic.LoadUint32(&file.ready) != 0 {
		return nil
	} else if err := self.openFile(file); err != nil {
		return fmt.Errorf("failed to open data file: %w", err)
	}
	atomic.StoreUint32(&file.ready, 1)
	return nil
}

func (self *database) mapRaw(file *dataFile, handle *os.File, size int64) error {
	writable, length := self.writable(), HeaderSize+self.config.FileSize
	if size < int64(length) && !writable {
		return fmt.Errorf("file is too short (%v)", size)
	} else if size < int64(length) {
		if err := handle.Truncate(int64(length)); err != nil {
			return fmt.Errorf("failed to extend file: %w", err)
		}
	}
	data, freeFunc, err := mapFile(handle, length, writable)
	if err != nil {
		return fmt.Errorf("failed to map file: %w", err)
	}
	file.packed, file.magic, file.data, file.freeFunc = false, HeaderMagic, data, freeFunc
	if writable && binary.NativeEndian.Uint64(data) != HeaderMagic {
		self.writeHeader(file)
	}
	self.locateRecords(file)
	return nil
}

func (self *database) readConfig(configPath string, config Config) error {
	if _, err := toml.DecodeFile(configPath, &self.config); err != nil {
		return fmt.Errorf("failed to read config '%v': %w", configPath, err)
	} else if self.config.Version == 0 {
		return fmt.Errorf("config '%v' has no version, database is damaged or unsupported",
			configPath)
	} else if self.config.Version != CurrentVersion {
		return fmt.Errorf("unsupported version (%v) of config '%v', expected (%v)",
			self.config.Version, configPath, CurrentVersion)
	} else if self.config.RecordSize < KeySize || self.config.FileSize < self.config.RecordSize {
		return fmt.Errorf("invalid config '%v'", configPath)
	} else if (config.FileSize != 0 && config.FileSize != self.config.FileSize) ||
		(config.RecordSize != 0 && config.RecordSize != self.config.RecordSize) ||
		(config.UUID != "" && config.UUID != self.config.UUID) ||
		(config.Type != "" && config.Type != self.config.Type) ||
		(config.Filter != FilterNone && config.Filter != self.config.Filter) {
		return fmt.Errorf("config does not match '%v'", configPath)
	} else if self.uuid, err = ParseUUID(self.config.UUID); err != nil {
		return fmt.Errorf("failed to parse UUID of config '%v': %w", configPath, err)
	} else if err = checkType(self.config.Type); err != nil {
		return fmt.Errorf("failed to check data type of config '%v': %w", configPath, err)
	} else if err = checkFilter(self.config.Filter, self.config.RecordSize); err != nil {
		return fmt.Errorf("failed to check filter of config '%v': %w", configPath, err)
	}
	self.dataType = makeDataType(self.config.Type)
	self.config.Log = config.Log
	if config.BatchSize > 0 {
		self.config.BatchSize = config.BatchSize
	} else if self.config.BatchSize <= 0 {
		self.config.BatchSize = self.config.FileSize
	}
	if config.BatchCount > 0 {
		self.config.BatchCount = config.BatchCount
	}
	if config.BatchTimeout > 0 {
		self.config.BatchTimeout = config.BatchTimeout
	} else if self.config.BatchTimeout <= 0 {
		self.config.BatchTimeout = DefaultTimeout
	}
	if err := applyCompression(&self.config, config); err != nil {
		return fmt.Errorf("failed to apply compression config: %w", err)
	} else if err = applyJournal(&self.config, config); err != nil {
		return fmt.Errorf("failed to apply journal config: %w", err)
	}
	self.config.Prefetch = prefetchFiles(config.Prefetch, self.config)
	return nil
}

func (self *database) recordKey(data []byte, index int) uint64 {
	offset := index * self.config.RecordSize
	return binary.NativeEndian.Uint64(data[offset : offset+KeySize])
}

func (self *database) records(file *dataFile) []byte {
	return file.data[file.offset : file.offset+file.count*self.config.RecordSize]
}

func (self *database) renameFile(file *dataFile, name uint64) error {
	source, target := self.dataPath(file.name), self.dataPath(name)
	if _, err := os.Lstat(target); err == nil {
		return fmt.Errorf("data file '%v' already exists: %w", target, os.ErrExist)
	} else if err = os.Rename(source, target); err != nil {
		return fmt.Errorf("failed to rename data file '%v' to '%v': %w", source, target, err)
	}
	file.name = name
	return nil
}

func (self *database) replaceForeign(file *dataFile, handle *os.File, owner UUID) error {
	path := self.dataPath(file.name)
	if !self.writable() {
		self.log.Warn("database '%v': data file '%v' belongs to database '%v', it is skipped",
			self.path, path, owner)
		file.offset, file.count, file.data = 0, 0, nil
		return nil
	}
	self.log.Warn("database '%v': data file '%v' belongs to database '%v', it is removed",
		self.path, path, owner)
	// NOTE: The records are dropped and an empty file keeps the name, so the list of files of
	// a reader stays valid; compaction merges the empty file into a neighbour later.
	if err := handle.Truncate(0); err != nil {
		return fmt.Errorf("failed to remove foreign data file '%v': %w", path, err)
	}
	return self.initFile(file, handle)
}

func (self *database) report(err error) error {
	if err != nil {
		self.log.Error("database '%v': %v", self.path, err)
	}
	return err
}

func (self *database) room(index int) int {
	if index < 0 {
		return 0
	}
	file := &self.files[index]
	return (HeaderSize+self.config.FileSize-file.offset)/self.config.RecordSize - file.count
}

func (self *database) scan() error {
	entries, err := os.ReadDir(self.path)
	if err != nil {
		return fmt.Errorf("failed to read directory '%v': %w", self.path, err)
	}
	// NOTE: ReadDir sorts by name, and zero-padded names sort as their keys.
	for _, entry := range entries {
		if name := entry.Name(); self.writable() && strings.HasSuffix(name, TempSuffix) {
			self.log.Warn("database '%v': unfinished temporary file '%v' is removed", self.path,
				name)
			if err = os.Remove(filepath.Join(self.path, name)); err != nil {
				return fmt.Errorf("failed to remove temporary file '%v': %w", name, err)
			}
		} else if key, ok := parseFileName(name); ok && entry.Type().IsRegular() {
			self.files = append(self.files, dataFile{name: key, freeFunc: NilFreeFunc})
		}
	}
	if !self.recovering {
		return nil
	}
	for index := range self.files {
		if err = self.openLazy(&self.files[index]); err != nil {
			return fmt.Errorf("failed to open data file %v: %w", index, err)
		}
	}
	// NOTE: A crash may leave keys of a file in the next one; the journal replays them.
	for index := 1; index < len(self.files); index++ {
		if err = self.cutFile(index-1, self.files[index].name); err != nil {
			return fmt.Errorf("failed to cut data file %v: %w", index-1, err)
		}
	}
	return nil
}

func (self *database) searchName(key uint64) int {
	result := sort.Search(len(self.files), func(index int) bool {
		return self.files[index].name > key
	})
	return max(result-1, 0)
}

func (self *database) signLock() error {
	if _, err := self.lock.WriteAt([]byte(self.config.UUID+"\n"), 0); err != nil {
		return fmt.Errorf("failed to write lock file '%v': %w", self.lock.Name(), err)
	}
	return nil
}

func (self *database) truncate() error {
	entries, err := os.ReadDir(self.path)
	if err != nil {
		return fmt.Errorf("failed to read directory '%v': %w", self.path, err)
	}
	for _, entry := range entries {
		if _, ok := parseFileName(entry.Name()); !ok || !entry.Type().IsRegular() {
			continue
		}
		path := filepath.Join(self.path, entry.Name())
		if err = os.Remove(path); err != nil {
			return fmt.Errorf("failed to remove data file '%v': %w", path, err)
		}
	}
	if err = os.Remove(self.journalPath()); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("failed to remove journal: %w", err)
	}
	return nil
}

func (self *database) unlockDatabase() {
	if self.lock != nil {
		_ = os.Remove(self.lock.Name())
		_ = self.lock.Close()
		self.lock = nil
	}
}

func (self *database) writable() bool {
	return self.mode&ModeAccess != ModeReadOnly
}

func (self *database) writeCount(file *dataFile) {
	// NOTE: A packed file gets its count when it is stored; a read-only mapping stays as is.
	if file.packed || len(file.data) < HeaderSize || !self.writable() {
		return
	} else if count := uint64(file.count); binary.NativeEndian.Uint64(
		file.data[CountOffset:]) != count {
		binary.NativeEndian.PutUint64(file.data[CountOffset:], count)
		file.dirty = true
	}
}

func (self *database) writeHeader(file *dataFile) {
	file.dirty = true
	binary.NativeEndian.PutUint64(file.data, HeaderMagic)
	binary.NativeEndian.PutUint64(file.data[CountOffset:UUIDOffset], uint64(file.count))
	copy(file.data[UUIDOffset:FilterOffset], self.uuid[:])
	// NOTE: A raw file keeps its records as they are, the filter works only for packed files.
	binary.NativeEndian.PutUint64(file.data[FilterOffset:TypeOffset], FilterNone)
	copy(file.data[TypeOffset:HeaderSize], self.dataType[:])
}
