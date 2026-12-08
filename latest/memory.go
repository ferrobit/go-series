package latest

import (
	"runtime"
	"sync"
)

type memoryPool struct {
	mutex   sync.Mutex
	limit   int64
	need    int64
	used    int64
	spare   int64
	free    map[int][][]byte
	scratch [][]byte
	slots   chan *storeSlot
	members map[*database]*poolMember
}

type poolMember struct {
	need      int64
	used      int64
	size      int64
	shrinking bool
}

// MemoryStatus tells the memory that the open databases of the process share, as [Memory]
// returns it. Sizes are in bytes.
type MemoryStatus struct {
	// Limit is the most memory the unpacked files of all open databases may take; zero means
	// no limit.
	Limit int64
	// Need is the memory the open databases would take with full caches: CacheFiles unpacked
	// files each.
	Need int64
	// Cached is the memory of the unpacked files the open databases hold now.
	Cached int64
	// Free is the memory of unpacked files kept for the next reads.
	Free int64
	// Scratch is the number of buffers of packed files kept for the next reads and packs.
	Scratch int
	// Slots is the number of files all open databases may pack at once.
	Slots int
	// Databases is the number of open databases.
	Databases int
}

const (
	// DefaultMemoryLimit is the default limit of the memory of the unpacked files of all open
	// databases, 1 GiB.
	DefaultMemoryLimit = int64(1 << 30)
	// ScratchBuffers is the most buffers of packed files kept for the next reads and packs.
	ScratchBuffers = 4
)

// NOTE: The only mutable global of the package: one budget for all databases of the process.
var pool = makeMemoryPool(DefaultMemoryLimit)

// Memory returns the memory that the open databases of the process share.
func Memory() MemoryStatus {
	return pool.status()
}

// SetMemoryLimit sets the most memory the unpacked files of all open databases may take, in
// bytes; zero or less means no limit. While the databases need less than the limit, every one
// keeps CacheFiles files. Over the limit every database keeps its part of the limit, in
// proportion to its need, but at least two files. The limit is soft: a read never waits for
// memory; the database that reads gives back its oldest files at once, the others in the
// background.
func SetMemoryLimit(limit int64) {
	pool.setLimit(limit)
}

func makeMemoryPool(limit int64) *memoryPool {
	return &memoryPool{limit: max(limit, 0), free: make(map[int][][]byte),
		members: make(map[*database]*poolMember)}
}

func (self *memoryPool) budget() int64 {
	if self.limit > 0 {
		return min(self.limit, self.need)
	}
	return self.need
}

func (self *memoryPool) cacheFiles(database *database) int {
	result := max(database.config.CacheFiles, 1)
	self.mutex.Lock()
	defer self.mutex.Unlock()
	if member, ok := self.members[database]; ok {
		result = min(result, int(self.share(member)/member.size))
	}
	return result
}

func (self *memoryPool) join(database *database) {
	size := int64(HeaderSize + database.config.FileSize)
	need := size * int64(max(database.config.CacheFiles, 1))
	self.mutex.Lock()
	defer self.mutex.Unlock()
	if _, ok := self.members[database]; !ok {
		self.members[database] = &poolMember{need: need, size: size}
		self.need += need
	}
}

// NOTE: A database leaves after Free has given back its files and its packing has ended; the
// buffers kept for reuse shrink with the need, all of them go when the last database closes.
func (self *memoryPool) leave(database *database) {
	self.mutex.Lock()
	defer self.mutex.Unlock()
	member, ok := self.members[database]
	if !ok {
		return
	}
	delete(self.members, database)
	self.need, self.used = self.need-member.need, self.used-member.used
	if len(self.members) == 0 {
		clear(self.free)
		self.spare, self.scratch, self.slots = 0, nil, nil
		return
	}
	for size, buffers := range self.free {
		for len(buffers) != 0 && self.spare > self.spareLimit(size) {
			buffers, self.spare = buffers[:len(buffers)-1], self.spare-int64(size)
		}
		self.free[size] = buffers
	}
}

func (self *memoryPool) put(database *database, buffer []byte) {
	size := len(buffer)
	self.mutex.Lock()
	defer self.mutex.Unlock()
	if member, ok := self.members[database]; ok {
		member.used, self.used = member.used-int64(size), self.used-int64(size)
	}
	if len(self.members) != 0 && self.spare+int64(size) <= self.spareLimit(size) {
		self.free[size] = append(self.free[size], buffer)
		self.spare += int64(size)
	}
}

func (self *memoryPool) putScratch(buffer []byte) {
	self.mutex.Lock()
	defer self.mutex.Unlock()
	if buffer != nil && len(self.members) != 0 && len(self.scratch) < ScratchBuffers {
		self.scratch = append(self.scratch, buffer)
	}
}

// NOTE: Over the limit the databases above their share are asked to trim their caches; the one
// that takes the buffer trims its own after the read.
func (self *memoryPool) reclaim(taker *database) {
	if self.limit <= 0 || self.used <= self.limit {
		return
	}
	for database, member := range self.members {
		if database != taker && !member.shrinking && member.used > self.share(member) {
			member.shrinking = true
			go database.shrink()
		}
	}
}

func (self *memoryPool) setLimit(limit int64) {
	self.mutex.Lock()
	defer self.mutex.Unlock()
	self.limit = max(limit, 0)
	self.reclaim(nil)
}

// NOTE: Over the limit every database keeps its part of the limit in proportion to its need,
// but at least two files: the one it reads and the next one.
func (self *memoryPool) share(member *poolMember) int64 {
	if self.limit <= 0 || self.need <= self.limit {
		return member.need
	}
	part := int64(float64(self.limit) * float64(member.need) / float64(self.need))
	return max(part, 2*member.size)
}

func (self *memoryPool) shrunk(database *database) {
	self.mutex.Lock()
	defer self.mutex.Unlock()
	if member, ok := self.members[database]; ok {
		member.shrinking = false
	}
}

// NOTE: Free files are kept for the next reads, up to a sixteenth of the budget but at least two
// files, so that a database that reads one file after another does not allocate every one.
func (self *memoryPool) spareLimit(size int) int64 {
	return max(self.budget()/16, 2*int64(size))
}

func (self *memoryPool) status() MemoryStatus {
	self.mutex.Lock()
	defer self.mutex.Unlock()
	return MemoryStatus{Limit: self.limit, Need: self.need, Cached: self.used, Free: self.spare,
		Scratch: len(self.scratch), Slots: cap(self.slots), Databases: len(self.members)}
}

// NOTE: All databases share the packing slots: no more files are packed at once than the cores
// can run, however many databases write.
func (self *memoryPool) storeSlots() chan *storeSlot {
	self.mutex.Lock()
	defer self.mutex.Unlock()
	if self.slots == nil {
		count := max(runtime.GOMAXPROCS(0), 1)
		self.slots = make(chan *storeSlot, count)
		for range count {
			self.slots <- &storeSlot{}
		}
	}
	return self.slots
}

func (self *memoryPool) take(database *database, size int) []byte {
	var result []byte
	self.mutex.Lock()
	if buffers := self.free[size]; len(buffers) != 0 {
		result, self.free[size] = buffers[len(buffers)-1], buffers[:len(buffers)-1]
		self.spare -= int64(size)
	}
	if member, ok := self.members[database]; ok {
		member.used, self.used = member.used+int64(size), self.used+int64(size)
	}
	self.reclaim(database)
	self.mutex.Unlock()
	if result == nil {
		result = make([]byte, size)
	}
	return result
}

func (self *memoryPool) takeScratch() []byte {
	self.mutex.Lock()
	defer self.mutex.Unlock()
	if length := len(self.scratch); length != 0 {
		result := self.scratch[length-1]
		self.scratch = self.scratch[:length-1]
		return result
	}
	return nil
}

// NOTE: The pool asks a database over its share to trim its cache; the trim runs like a read, so
// it waits for a writer and does not stop readers for long.
func (self *database) shrink() {
	self.locker.RLock()
	self.cache.Lock()
	err := self.trimCache()
	self.cache.Unlock()
	self.locker.RUnlock()
	_ = self.report(err)
	pool.shrunk(self)
}
