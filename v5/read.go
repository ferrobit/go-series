package v5

import (
	"fmt"
	"slices"
)

func (self *database) Read(key uint64, target Slice) (int, error) {
	return self.ReadBatch(nil, key, target)
}

func (self *database) ReadBatch(batch Batch, key uint64, target Slice) (int, error) {
	count, err := self.internalReadBatch(batch, key, target)
	if self.report(err) != nil {
		return count, fmt.Errorf("series.ReadBatch failed: %w", err)
	}
	return count, nil
}

func (self *database) internalReadBatch(batch Batch, key uint64, target Slice) (int, error) {
	if buffer, err := self.ownBatch(batch); err != nil {
		return 0, fmt.Errorf("failed to check batch: %w", err)
	} else if buffer != nil {
		buffer.locker.Lock()
		err = buffer.flush()
		buffer.locker.Unlock()
		if err != nil {
			return 0, fmt.Errorf("failed to flush batch: %w", err)
		}
	}
	self.locker.RLock()
	defer self.locker.RUnlock()
	return self.read(key, target)
}

func (self *database) read(key uint64, target Slice) (int, error) {
	if err := self.checkAccess(ModeWriteOnly); err != nil {
		return 0, fmt.Errorf("failed to check access: %w", err)
	} else if err := self.checkSlice(target); err != nil {
		return 0, fmt.Errorf("failed to check target slice: %w", err)
	}
	recordSize, buffer := self.config.RecordSize, target.Data()
	limit, result := target.Count(), 0
	fileIdx := self.searchName(key)
	for ; fileIdx < len(self.files) && result < limit; fileIdx++ {
		file := &self.files[fileIdx]
		if err := self.openLazy(file); err != nil {
			return result, fmt.Errorf("failed to open data file %v: %w", fileIdx, err)
		} else if count, err := self.readFile(file, key,
			buffer[result*recordSize:limit*recordSize]); err != nil {
			return result, fmt.Errorf("failed to read data file %v: %w", fileIdx, err)
		} else if count != 0 {
			result += count
			// NOTE: Keys after the last returned one skip duplicates left by a crash.
			key = self.recordKey(buffer, result-1) + 1
		}
	}
	self.prefetchNext(fileIdx - 1)
	return result, nil
}

// NOTE: A packed file is unpacked and its records are copied without the cache lock, so readers
// of other files go on at the same time; the file is pinned while it is read, so no trim takes
// it away.
func (self *database) readFile(file *dataFile, key uint64, buffer []byte) (int, error) {
	if file.count == 0 {
		return 0, nil
	} else if file.packed {
		if err := self.pinFile(file); err != nil {
			return 0, fmt.Errorf("failed to load data file: %w", err)
		}
		defer self.unpinFile(file)
	}
	recordSize, records := self.config.RecordSize, self.records(file)
	position := self.searchRecord(records, file.count, key)
	count := min(file.count-position, len(buffer)/recordSize)
	copy(buffer, records[position*recordSize:(position+count)*recordSize])
	return count, nil
}

// NOTE: pinFile makes the records of a packed file ready and pins it (unpinFile): a file being
// unpacked by another reader or a prefetcher is waited for, else the reader unpacks it itself
// without the cache lock, with a buffer of packed records of its own.
func (self *database) pinFile(file *dataFile) error {
	self.cache.Lock()
	defer self.cache.Unlock()
	packer := self.getPacker()
	for file.data == nil {
		if slices.Contains(self.loading, file.name) {
			self.loaded.Wait()
			continue
		}
		self.loading = append(self.loading, file.name)
		data, packed := self.takeBuffer(), []byte(nil)
		if length := len(packer.prefetch); length != 0 {
			packed, packer.prefetch = packer.prefetch[length-1], packer.prefetch[:length-1]
		}
		self.cache.Unlock()
		err := self.unpackRecords(file, &packed, data)
		self.cache.Lock()
		packer.prefetch = append(packer.prefetch, packed)
		if index := slices.Index(self.loading, file.name); index >= 0 {
			self.loading = slices.Delete(self.loading, index, index+1)
		}
		self.loaded.Broadcast()
		if err != nil {
			self.putBuffer(data)
			return err
		}
		file.data = data
	}
	packer.clock++
	file.used, file.readers = packer.clock, file.readers+1
	return nil
}

// NOTE: unpinFile lets the cache trim a file read again.
func (self *database) unpinFile(file *dataFile) {
	self.cache.Lock()
	defer self.cache.Unlock()
	file.readers--
	_ = self.report(self.trimCache())
}

func (self *database) searchRecord(data []byte, count int, key uint64) int {
	offset, length := 0, count
	for offset < length {
		middle := int(uint(offset+length) >> 1)
		if self.recordKey(data, middle) < key {
			offset = middle + 1
		} else {
			length = middle
		}
	}
	return offset
}

func (self *database) searchEnd(data []byte, count int) int {
	offset, length := 0, count
	for offset < length {
		middle := int(uint(offset+length) >> 1)
		if self.recordKey(data, middle) != 0 {
			offset = middle + 1
		} else {
			length = middle
		}
	}
	return offset
}

func (self *database) searchHead(data []byte, count int) int {
	offset, length := 0, count
	for offset < length {
		middle := int(uint(offset+length) >> 1)
		if self.recordKey(data, middle) == HeadKey {
			offset = middle + 1
		} else {
			length = middle
		}
	}
	return offset
}
