package latest

import (
	"errors"
	"fmt"
	"os"
	"slices"
)

func (self *database) Write(source Slice) error {
	return self.WriteBatch(nil, source)
}

func (self *database) WriteBatch(batch Batch, source Slice) error {
	if err := self.report(self.internalWriteBatch(batch, source)); err != nil {
		return fmt.Errorf("series.WriteBatch failed: %w", err)
	}
	return nil
}

func (self *database) internalWriteBatch(batch Batch, source Slice) error {
	if buffer, err := self.ownBatch(batch); err != nil {
		return fmt.Errorf("failed to check batch: %w", err)
	} else if buffer != nil {
		buffer.locker.Lock()
		defer buffer.locker.Unlock()
		return buffer.write(source)
	}
	return self.writeRecords(source)
}

func (self *database) writeRecords(source Slice) error {
	self.lockWrite()
	defer self.locker.Unlock()
	if err := self.write(source); err != nil {
		return err
	} else if err = self.trimCache(); err != nil {
		return fmt.Errorf("failed to trim cache: %w", err)
	} else if self.journal != nil && self.journal.size > int64(self.config.JournalSize) {
		if err = self.checkpoint(); err != nil {
			return fmt.Errorf("failed to checkpoint journal: %w", err)
		}
	}
	select {
	case self.kick <- struct{}{}:
	default:
	}
	return nil
}

func (self *database) write(source Slice) error {
	recordSize, data := self.config.RecordSize, source.Data()
	if err := self.checkAccess(ModeReadOnly); err != nil {
		return fmt.Errorf("failed to check access: %w", err)
	} else if err := self.checkSlice(source); err != nil {
		return fmt.Errorf("failed to check source slice: %w", err)
	} else if err := self.checkOrder(data); err != nil {
		return fmt.Errorf("failed to check record order: %w", err)
	} else if len(data) < recordSize {
		return nil
	} else if err := self.appendJournal(data); err != nil {
		return fmt.Errorf("failed to journal records: %w", err)
	}
	self.changes++
	for offset := 0; offset < len(data); {
		if len(self.files) == 0 {
			if err := self.createFile(0, self.recordKey(data, 0)); err != nil {
				return fmt.Errorf("failed to add data file: %w", err)
			}
		}
		target, end := self.searchName(self.recordKey(data[offset:], 0)), len(data)
		if next := target + 1; next < len(self.files) {
			end = offset + self.searchRecord(data[offset:], (len(data)-offset)/recordSize,
				self.files[next].name)*recordSize
		}
		if err := self.putRecords(target, data[offset:end]); err != nil {
			return fmt.Errorf("failed to put records into data file %v: %w", target, err)
		}
		offset = end
	}
	return nil
}

func (self *database) appendFile(file *dataFile, data []byte) {
	copy(file.data[file.offset+file.count*self.config.RecordSize:], data)
	file.count += len(data) / self.config.RecordSize
	file.dirty, file.touched = true, true
	self.writeCount(file)
}

func (self *database) appendRecords(index int, data []byte) error {
	recordSize := self.config.RecordSize
	for len(data) != 0 {
		if self.room(index) == 0 {
			if index == len(self.files)-1 {
				// NOTE: A full file at the end is not changed by appends any more, so it is
				// packed in the background while the next one fills.
				self.packFile(&self.files[index])
			}
			if err := self.createFile(index+1, self.recordKey(data, 0)); err != nil {
				return fmt.Errorf("failed to add data file %v: %w", index+1, err)
			}
			index++
		}
		length := min(self.room(index), len(data)/recordSize) * recordSize
		self.appendFile(&self.files[index], data[:length])
		data = data[length:]
	}
	return nil
}

func (self *database) checkOrder(data []byte) error {
	count := len(data) / self.config.RecordSize
	if count != 0 && self.recordKey(data, 0) == 0 {
		return errors.New("record 0 key is zero")
	} else if count != 0 && self.recordKey(data, count-1) == HeadKey {
		return fmt.Errorf("record %v key '%v' is reserved", count-1, HeadKey)
	}
	for index := 1; index < count; index++ {
		if key, previous := self.recordKey(data, index), self.recordKey(data, index-1); key <= previous {
			return fmt.Errorf("record %v key '%v' is not greater than '%v'", index, key, previous)
		}
	}
	return nil
}

func (self *database) createFile(index int, name uint64) error {
	path := self.dataPath(name)
	handle, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return fmt.Errorf("failed to create data file '%v': %w", path, err)
	}
	defer handle.Close()
	file := dataFile{name: name, ready: 1, touched: true, freeFunc: NilFreeFunc}
	if err = self.initFile(&file, handle); err != nil {
		return fmt.Errorf("failed to initialize data file '%v': %w", path, err)
	}
	self.files = slices.Insert(self.files, index, file)
	return nil
}

func (self *database) initFile(file *dataFile, handle *os.File) error {
	file.offset, file.count, file.dirty = HeaderSize, 0, true
	if self.compressing() {
		packer := self.getPacker()
		packer.clock++
		file.packed, file.magic, file.data = true, self.codecMagic(), self.getBuffer()
		file.used = packer.clock
		return nil
	}
	length := HeaderSize + self.config.FileSize
	if err := handle.Truncate(int64(length)); err != nil {
		return fmt.Errorf("failed to resize file: %w", err)
	} else if file.data, file.freeFunc, err = mapFile(handle, length, true); err != nil {
		return fmt.Errorf("failed to map file: %w", err)
	}
	file.packed, file.magic = false, HeaderMagic
	self.writeHeader(file)
	return nil
}

func (self *database) mergeRecords(index int, data []byte) error {
	recordSize, file := self.config.RecordSize, &self.files[index]
	self.merged = resizeBuffer(self.merged, file.count*recordSize)
	saved := self.merged
	copy(saved, self.records(file))
	if err := self.appendMoved(saved, data); err != nil {
		return fmt.Errorf("failed to journal moved records: %w", err)
	}
	clear(file.data[HeaderSize : file.offset+file.count*recordSize])
	file.offset, file.count = HeaderSize, 0
	first, second := 0, 0
	for first < len(saved) || second < len(data) {
		var record []byte
		if second == len(data) || first < len(saved) &&
			self.recordKey(saved[first:], 0) < self.recordKey(data[second:], 0) {
			record, first = saved[first:first+recordSize], first+recordSize
		} else {
			if first < len(saved) && self.recordKey(saved[first:], 0) == self.recordKey(data[second:], 0) {
				first += recordSize
			}
			record, second = data[second:second+recordSize], second+recordSize
		}
		if self.room(index) == 0 {
			if err := self.createFile(index+1, self.recordKey(record, 0)); err != nil {
				return fmt.Errorf("failed to add data file %v: %w", index+1, err)
			}
			index++
		}
		self.appendFile(&self.files[index], record)
	}
	return nil
}

func (self *database) putRecords(index int, data []byte) error {
	file := &self.files[index]
	if err := self.settleFile(file); err != nil {
		return fmt.Errorf("failed to finish storing data file: %w", err)
	} else if err = self.openLazy(file); err != nil {
		return fmt.Errorf("failed to open data file: %w", err)
	} else if err = self.loadFile(file); err != nil {
		return fmt.Errorf("failed to load data file: %w", err)
	}
	recordSize, records := self.config.RecordSize, self.records(file)
	count, key := len(data)/recordSize, self.recordKey(data, 0)
	if key < file.name {
		// NOTE: The name stays the lower bound of keys, so new files never take it.
		if err := self.renameFile(file, key); err != nil {
			return fmt.Errorf("failed to rename data file: %w", err)
		}
	}
	file.touched = true
	if file.count == 0 || key > self.lastKey(file) {
		return self.appendRecords(index, data)
	} else if position := self.searchRecord(records, file.count,
		key); position+count <= file.count &&
		self.sameKeys(records[position*recordSize:], data) {
		copy(records[position*recordSize:], data)
		file.dirty = true
		return nil
	}
	return self.mergeRecords(index, data)
}

func (self *database) sameKeys(records, data []byte) bool {
	for offset := 0; offset < len(data); offset += self.config.RecordSize {
		if self.recordKey(records[offset:], 0) != self.recordKey(data[offset:], 0) {
			return false
		}
	}
	return true
}
