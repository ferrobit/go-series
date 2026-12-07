package latest

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
)

func (self *database) Check() error {
	self.locker.RLock()
	defer self.locker.RUnlock()
	if err := self.report(self.check()); err != nil {
		return fmt.Errorf("series.Check failed: %w", err)
	}
	return nil
}

func (self *database) check() error {
	var previous uint64
	for index := range self.files {
		file := &self.files[index]
		if err := self.openLazy(file); err != nil {
			return fmt.Errorf("failed to open data file %v '%v': %w", index, file.name, err)
		} else if previous, err = self.checkLoaded(file, previous); err != nil {
			return fmt.Errorf("failed to check data file %v '%v': %w", index, file.name, err)
		}
	}
	return nil
}

func (self *database) checkLoaded(file *dataFile, previous uint64) (uint64, error) {
	if !file.packed {
		return self.checkFile(file, previous)
	}
	self.cache.Lock()
	defer self.cache.Unlock()
	if err := self.loadFile(file); err != nil {
		return 0, fmt.Errorf("failed to load packed data file: %w", err)
	} else if previous, err = self.checkFile(file, previous); err != nil {
		return 0, err
	}
	return previous, self.trimCache()
}

func (self *database) checkFile(file *dataFile, previous uint64) (uint64, error) {
	recordSize, size := self.config.RecordSize, HeaderSize+self.config.FileSize
	if file.count < 0 || file.count > self.capacity() {
		return 0, fmt.Errorf("invalid record count (%v)", file.count)
	} else if file.count == 0 {
		return previous, nil
	} else if file.offset < HeaderSize || file.offset+file.count*recordSize > len(file.data) {
		return 0, fmt.Errorf("records (%v at %v) exceed mapping", file.count, file.offset)
	}
	records := self.records(file)
	if first := self.recordKey(records, 0); file.name > first {
		return 0, fmt.Errorf("name is greater than first key '%v'", first)
	} else if first <= previous {
		return 0, fmt.Errorf("first key '%v' is not greater than '%v'", first, previous)
	}
	for index := 1; index < file.count; index++ {
		if key, prior := self.recordKey(records, index),
			self.recordKey(records, index-1); key <= prior {
			return 0, fmt.Errorf("record %v key '%v' is not greater than '%v'", index, key, prior)
		}
	}
	if end := file.offset + file.count*recordSize; end+KeySize <= size &&
		binary.NativeEndian.Uint64(file.data[end:]) != 0 {
		return 0, fmt.Errorf("record %v after the last one is not empty", file.count)
	} else if file.packed {
		return self.lastKey(file), nil
	} else if magic := binary.NativeEndian.Uint64(file.data); magic != HeaderMagic {
		return 0, fmt.Errorf("invalid header magic (%#x)", magic)
	} else if owner := file.data[UUIDOffset:FilterOffset]; !bytes.Equal(owner, self.uuid[:]) {
		return 0, fmt.Errorf("invalid header UUID '%v'", UUID(owner))
	} else if kind := file.data[TypeOffset:HeaderSize]; !bytes.Equal(kind, self.dataType[:]) {
		return 0, fmt.Errorf("invalid header data type '%v'", typeName(kind))
	} else if count := binary.NativeEndian.Uint64(file.data[CountOffset:]); self.writable() &&
		count != uint64(file.count) {
		return 0, fmt.Errorf("header record count (%v) does not match (%v)", count, file.count)
	}
	for offset := HeaderSize; offset < file.offset; offset += recordSize {
		if key := binary.NativeEndian.Uint64(file.data[offset:]); key != HeadKey {
			return 0, fmt.Errorf("head key '%v' at %v is not filled", key, offset)
		}
	}
	if info, err := os.Stat(self.dataPath(file.name)); err != nil {
		return 0, fmt.Errorf("failed to stat data file: %w", err)
	} else if actual := int(info.Size()); actual != size {
		return 0, fmt.Errorf("file size (%v) does not match expected size (%v)", actual, size)
	}
	return self.lastKey(file), nil
}
