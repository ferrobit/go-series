package latest

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

type recordBatch struct {
	locker   sync.Mutex
	database *database
	buffer   []byte
	length   int
	limit    int
	timer    *time.Timer
	failure  error
	freed    bool
}

var _ Batch = &recordBatch{}

func (self *database) NewBatch() (Batch, FreeFunc, error) {
	if err := self.report(self.checkAccess(ModeReadOnly)); err != nil {
		return nil, NilFreeFunc, fmt.Errorf("series.NewBatch failed: %w", err)
	}
	recordSize := self.config.RecordSize
	size := max(self.config.BatchSize/recordSize, 1) * recordSize
	result := &recordBatch{database: self, buffer: make([]byte, size)}
	result.timer = time.AfterFunc(time.Hour, result.expire)
	result.timer.Stop()
	return result, result.Free, nil
}

func (self *recordBatch) Flush() error {
	self.locker.Lock()
	defer self.locker.Unlock()
	if err := self.database.report(self.flush()); err != nil {
		return fmt.Errorf("series.Batch.Flush failed: %w", err)
	}
	return nil
}

func (self *recordBatch) Free() {
	self.locker.Lock()
	defer self.locker.Unlock()
	if !self.freed {
		self.timer.Stop()
		// NOTE: Free cannot return errors, it logs them; call Flush before Free to check them.
		_ = self.database.report(self.flush())
		self.freed = true
	}
}

func (self *database) ownBatch(batch Batch) (*recordBatch, error) {
	if batch == nil {
		return nil, nil
	} else if result, ok := batch.(*recordBatch); !ok {
		return nil, fmt.Errorf("unsupported batch type '%T'", batch)
	} else if result == nil {
		return nil, nil
	} else if result.database != self {
		return nil, errors.New("batch belongs to another database")
	} else {
		return result, nil
	}
}

func (self *recordBatch) expire() {
	self.locker.Lock()
	defer self.locker.Unlock()
	if err := self.database.report(self.flush()); err != nil && self.failure == nil {
		self.failure = err
	}
}

func (self *recordBatch) flush() error {
	if self.freed {
		return errors.New("batch is freed")
	} else if err := self.failure; err != nil {
		self.failure = nil
		return fmt.Errorf("failed to flush batch in background: %w", err)
	} else if self.length == 0 {
		return nil
	}
	self.timer.Stop()
	recordSize := self.database.config.RecordSize
	source := MakeRawSlice(self.buffer[:self.length], recordSize)
	self.length = 0
	if err := self.database.writeRecords(source); err != nil {
		return fmt.Errorf("failed to write %v records: %w", source.Count(), err)
	}
	return nil
}

func (self *recordBatch) start() {
	database, recordSize := self.database, self.database.config.RecordSize
	self.limit = len(self.buffer) / recordSize
	if count := database.config.BatchCount; count > 0 {
		self.limit = min(self.limit, count)
	}
	database.locker.RLock()
	if length := len(database.files); length != 0 &&
		database.openLazy(&database.files[length-1]) == nil {
		if room := database.room(length - 1); room > 0 {
			self.limit = min(self.limit, room)
		}
	}
	database.locker.RUnlock()
	self.timer.Reset(database.config.BatchTimeout)
}

func (self *recordBatch) write(source Slice) error {
	database := self.database
	recordSize, data := database.config.RecordSize, source.Data()
	if err := database.checkSlice(source); err != nil {
		return fmt.Errorf("failed to check source slice: %w", err)
	} else if err := database.checkOrder(data); err != nil {
		return fmt.Errorf("failed to check record order: %w", err)
	} else if len(data) < recordSize {
		return nil
	} else if self.length != 0 && database.recordKey(data, 0) <=
		database.recordKey(self.buffer[self.length-recordSize:], 0) ||
		len(data) >= len(self.buffer) {
		if err := self.flush(); err != nil {
			return fmt.Errorf("failed to flush batch: %w", err)
		} else if err = database.writeRecords(source); err != nil {
			return fmt.Errorf("failed to write records: %w", err)
		}
		return nil
	}
	for offset := 0; offset < len(data); {
		if self.length == 0 {
			if err := self.flush(); err != nil {
				return fmt.Errorf("failed to flush batch: %w", err)
			}
			self.start()
		}
		length := min(len(data)-offset, self.limit*recordSize-self.length)
		copy(self.buffer[self.length:], data[offset:offset+length])
		self.length += length
		offset += length
		if self.length >= self.limit*recordSize {
			if err := self.flush(); err != nil {
				return fmt.Errorf("failed to flush full batch: %w", err)
			}
		}
	}
	return nil
}
