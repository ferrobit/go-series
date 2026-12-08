package latest

import (
	"runtime"
	"slices"
)

const (
	// PrefetchAuto picks the prefetch from the codec, the cache and the number of cores.
	PrefetchAuto = -1
	// PrefetchNone is the automatic prefetch of unpacked files.
	PrefetchNone = 2
	// PrefetchS2 is the largest automatic prefetch of S2, misa77 and misa77ec files.
	PrefetchS2 = 8
	// PrefetchZstd is the largest automatic prefetch of zstd files.
	PrefetchZstd = 3
)

func prefetchFiles(prefetch int, config Config) int {
	if prefetch >= 0 {
		return prefetch
	}
	// NOTE: S2 and misa77 decoding scales with cores; deeper prefetch than half of the cache
	// evicts prefetched files before they are read.
	limit := max(config.CacheFiles/2, 1)
	switch config.Compression {
	case CompressionS2, CompressionMisa77, CompressionMisa77EC:
		return min(runtime.NumCPU(), PrefetchS2, limit)
	case CompressionZstd:
		return min(PrefetchZstd, limit)
	default:
		return PrefetchNone
	}
}

func (self *database) lockWrite() {
	self.locker.Lock()
	// NOTE: Prefetchers use files without the database lock, so writers wait for them.
	self.prefetchers.Wait()
}

func (self *database) prefetchNext(index int) {
	next, count := index+1, self.config.Prefetch
	if count <= 0 || next >= len(self.files) {
		return
	}
	end := min(next+count, len(self.files))
	// NOTE: Files up to the last prefetched one inside the window were prefetched already.
	if last := self.prefetched.Load(); last >= self.files[next].name &&
		last <= self.files[end-1].name {
		for next < end && self.files[next].name <= last {
			next++
		}
	}
	if next == end {
		return
	}
	self.prefetched.Store(self.files[end-1].name)
	for position := next; position < end; position++ {
		if file := &self.files[position]; self.openLazy(file) != nil || file.count == 0 {
			continue
		} else if !file.packed {
			// NOTE: The hint is advisory; a failed madvise only loses the read-ahead.
			adviseData(file.data[:file.offset+file.count*self.config.RecordSize])
		} else if self.config.CacheFiles > count {
			self.prefetchPacked(file)
		}
	}
}

func (self *database) prefetchPacked(file *dataFile) {
	self.cache.Lock()
	defer self.cache.Unlock()
	if file.data != nil || slices.Contains(self.loading, file.name) {
		return
	}
	packer := self.getPacker()
	data, packed := self.takeBuffer(), []byte(nil)
	if length := len(packer.prefetch); length != 0 {
		packed, packer.prefetch = packer.prefetch[length-1], packer.prefetch[:length-1]
	}
	self.loading = append(self.loading, file.name)
	self.prefetchers.Go(func() {
		// NOTE: Decoding runs without the cache lock so readers keep using loaded files.
		err := self.report(self.unpackRecords(file, &packed, data))
		self.cache.Lock()
		defer self.cache.Unlock()
		// NOTE: Like the pool of buffers, the pool of packed buffers keeps no more than one
		// read-ahead needs; what parallel reads took more goes to the garbage collector.
		if len(packer.prefetch) < max(self.config.CacheFiles/2, 1) {
			packer.prefetch = append(packer.prefetch, packed)
		}
		self.loading = slices.DeleteFunc(self.loading, func(name uint64) bool {
			return name == file.name
		})
		if err != nil || file.data != nil {
			self.putBuffer(data)
		} else {
			packer.clock++
			file.data, file.used = data, packer.clock
			_ = self.report(self.trimCache())
		}
		self.loaded.Broadcast()
	})
}

func (self *database) waitLoading(file *dataFile) {
	for slices.Contains(self.loading, file.name) {
		self.loaded.Wait()
	}
}
