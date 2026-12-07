package latest

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"time"
)

func (self *database) Compact() error {
	if err := self.report(self.compact(nil)); err != nil {
		return fmt.Errorf("series.Compact failed: %w", err)
	}
	return nil
}

func (self *database) compact(done <-chan struct{}) error {
	if err := self.checkAccess(ModeReadOnly); err != nil {
		return fmt.Errorf("failed to check access: %w", err)
	}
	self.compactor.Lock()
	defer self.compactor.Unlock()
	for cursor, more := uint64(0), true; more; {
		select {
		case <-done:
			return nil
		default:
		}
		var err error
		if cursor, more, err = self.compactGroup(cursor); err != nil {
			return fmt.Errorf("failed to compact data files: %w", err)
		}
	}
	return nil
}

func (self *database) compactGroup(cursor uint64) (uint64, bool, error) {
	self.locker.RLock()
	index, first, last, err := self.findGroup(cursor)
	if err != nil || index == len(self.files) {
		self.locker.RUnlock()
		return 0, false, err
	}
	var merged dataFile
	changes, merging := self.changes, last-first >= 2
	if merging {
		merged, err = self.mergeFiles(first, last)
	}
	self.locker.RUnlock()
	if err != nil {
		return 0, false, fmt.Errorf("failed to merge data files %v-%v: %w", first, last-1, err)
	}
	self.lockWrite()
	defer self.locker.Unlock()
	if self.changes != changes && merging {
		self.releaseFile(&merged)
		if err = os.Remove(self.dataPath(merged.name) + MergeSuffix); err != nil {
			return 0, false, fmt.Errorf("failed to remove merged data file: %w", err)
		}
		return 0, false, nil
	} else if self.changes != changes {
		return 0, false, nil
	} else if !merging {
		self.files[index].touched = false
		return self.files[index].name + 1, true, nil
	} else if err = self.syncMerged(&merged); err != nil {
		self.releaseFile(&merged)
		return 0, false, fmt.Errorf("failed to sync merged data file: %w", err)
	} else if err = self.replaceFiles(first, last, merged); err != nil {
		return 0, false, fmt.Errorf("failed to replace data files %v-%v: %w", first, last-1, err)
	}
	self.log.Debug("database '%v': data files %v-%v are merged into '%v'", self.path, first,
		last-1, makeFileName(merged.name))
	return merged.name + 1, true, nil
}

func (self *database) runCompactor(delay time.Duration, kick, done <-chan struct{}) {
	timer, flusher := time.NewTimer(delay), time.NewTimer(self.config.CompressionDelay)
	defer timer.Stop()
	defer flusher.Stop()
	for {
		select {
		case <-done:
			return
		case <-kick:
			timer.Reset(delay)
			flusher.Reset(self.config.CompressionDelay)
		case <-timer.C:
			// NOTE: A failed background pass is logged and retried after the next write or reopen.
			_ = self.report(self.compact(done))
		case <-flusher.C:
			_ = self.report(self.flushPacked())
		}
	}
}

func (self *database) flushPacked() error {
	self.lockWrite()
	defer self.locker.Unlock()
	if self.journal != nil {
		if err := self.checkpoint(); err != nil {
			return fmt.Errorf("failed to checkpoint journal: %w", err)
		}
	} else if err := self.flushFiles(); err != nil {
		return fmt.Errorf("failed to flush packed data files: %w", err)
	} else if err = self.trimCache(); err != nil {
		return fmt.Errorf("failed to trim cache: %w", err)
	}
	return nil
}

func (self *database) findGroup(cursor uint64) (int, int, int, error) {
	capacity := self.capacity()
	for index := self.searchName(cursor); index < len(self.files); index++ {
		if !self.files[index].touched {
			continue
		} else if err := self.openLazy(&self.files[index]); err != nil {
			return 0, 0, 0, fmt.Errorf("failed to open data file %v: %w", index, err)
		}
		first, last, total := index, index+1, self.files[index].count
		for first > 0 && self.openLazy(&self.files[first-1]) == nil &&
			total+self.files[first-1].count <= capacity {
			first--
			total += self.files[first].count
		}
		for last < len(self.files) && self.openLazy(&self.files[last]) == nil &&
			total+self.files[last].count <= capacity {
			total += self.files[last].count
			last++
		}
		return index, first, last, nil
	}
	return len(self.files), 0, 0, nil
}

func (self *database) mergeFiles(first, last int) (dataFile, error) {
	name := self.files[first].name
	path := self.dataPath(name) + MergeSuffix
	result := dataFile{name: name, offset: HeaderSize, ready: 1, freeFunc: NilFreeFunc}
	for index := first; index < last; index++ {
		result.count += self.files[index].count
	}
	self.cache.Lock()
	defer self.cache.Unlock()
	if self.compressing() {
		result.packed, result.magic, result.data = true, self.codecMagic(), self.getBuffer()
		result.dirty = true
	} else if handle, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC,
		0o644); err != nil {
		return dataFile{}, fmt.Errorf("failed to create merged data file '%v': %w", path, err)
	} else {
		defer handle.Close()
		if err = handle.Truncate(int64(HeaderSize + self.config.FileSize)); err != nil {
			return dataFile{}, fmt.Errorf("failed to resize merged data file '%v': %w", path, err)
		} else if result.data, result.freeFunc, err = mapFile(handle,
			HeaderSize+self.config.FileSize, true); err != nil {
			return dataFile{}, fmt.Errorf("failed to map merged data file '%v': %w", path, err)
		}
	}
	if !result.packed {
		result.magic = HeaderMagic
		self.writeHeader(&result)
	}
	offset := HeaderSize
	for index := first; index < last; index++ {
		file := &self.files[index]
		if err := self.loadFile(file); err != nil {
			self.releaseFile(&result)
			return dataFile{}, fmt.Errorf("failed to load data file %v: %w", index, err)
		}
		offset += copy(result.data[offset:], self.records(file))
	}
	if err := self.storeFile(&result, path); err != nil {
		self.releaseFile(&result)
		return dataFile{}, fmt.Errorf("failed to store merged data file: %w", err)
	} else if err = self.trimCache(); err != nil {
		self.releaseFile(&result)
		return dataFile{}, fmt.Errorf("failed to trim cache: %w", err)
	}
	return result, nil
}

func (self *database) replaceFiles(first, last int, merged dataFile) error {
	// NOTE: A background store of a replaced file would write over the merged one; its records
	// are in the merged file, so a failed store is only logged.
	for index := first; index < last; index++ {
		_ = self.report(self.settleFile(&self.files[index]))
	}
	path := self.dataPath(merged.name)
	if err := os.Rename(path+MergeSuffix, path); err != nil {
		self.releaseFile(&merged)
		return fmt.Errorf("failed to rename merged data file '%v': %w", path, err)
	}
	if self.journal != nil {
		if err := syncPath(self.path); err != nil {
			return fmt.Errorf("failed to sync directory: %w", err)
		}
	}
	removed := slices.Clone(self.files[first+1 : last])
	self.releaseFile(&self.files[first])
	self.files = slices.Replace(self.files, first, last, merged)
	var result error
	for index := range removed {
		result = errors.Join(result, self.dropFile(&removed[index]))
	}
	return result
}

func (self *database) syncMerged(merged *dataFile) error {
	if self.journal == nil || merged.packed {
		return nil
	}
	return syncData(merged.data[:merged.offset+merged.count*self.config.RecordSize])
}

func (self *database) startCompactor(delay time.Duration) {
	self.kick, self.done = make(chan struct{}, 1), make(chan struct{})
	kick, done := self.kick, self.done
	self.group.Go(func() { self.runCompactor(delay, kick, done) })
}

func (self *database) stopCompactor() {
	if self.done != nil {
		close(self.done)
		self.group.Wait()
		self.done = nil
	}
}
