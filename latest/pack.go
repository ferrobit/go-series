package latest

import (
	"encoding/binary"
	"fmt"
	"runtime"

	"github.com/klauspost/compress/zstd"
)

type storeJob struct {
	path    string
	records []byte
	magic   uint64
	count   int
	durable bool
	done    bool
	err     error
}

type storeSlot struct {
	encoder  *zstd.Encoder
	filtered []byte
	packed   []byte
}

func (self *database) makeStoreJob(file *dataFile, path string) *storeJob {
	magic := file.magic
	if self.compressing() {
		magic = self.codecMagic()
	}
	return &storeJob{path: path, records: self.records(file), magic: magic, count: file.count,
		durable: self.journal != nil}
}

func (self *database) packFile(file *dataFile) {
	if !file.packed || !file.dirty || file.data == nil || file.store != nil {
		return
	}
	// NOTE: The job reads the buffer of the file, so the file is not changed or released until
	// settleFile has waited for it.
	job, slots := self.makeStoreJob(file, self.dataPath(file.name)), self.storeSlots()
	file.store = job
	self.storers.Go(func() {
		slot := <-slots
		err := self.packJob(slot, job)
		slots <- slot
		self.storeLocker.Lock()
		job.done, job.err = true, err
		self.stored.Broadcast()
		self.storeLocker.Unlock()
	})
}

func (self *database) packJob(slot *storeSlot, job *storeJob) error {
	records := job.records
	if filter := self.config.Filter; filter != FilterNone {
		slot.filtered = resizeBuffer(slot.filtered, self.config.FileSize)
		target := slot.filtered[:len(records)]
		encodeFilter(filter, self.config.RecordSize/FieldSize, records, target)
		records = target
	}
	header := slot.packed[:0]
	header = binary.NativeEndian.AppendUint64(header, job.magic)
	header = binary.NativeEndian.AppendUint64(header, uint64(job.count))
	header = append(header, self.uuid[:]...)
	header = binary.NativeEndian.AppendUint64(header, uint64(self.config.Filter))
	header = append(header, self.dataType[:]...)
	if packed, err := self.encodeRecords(slot, job.magic, header, records); err != nil {
		return fmt.Errorf("failed to pack data file '%v': %w", job.path, err)
	} else {
		slot.packed = packed
	}
	if err := writeFile(job.path, job.durable, slot.packed); err != nil {
		return fmt.Errorf("failed to write packed data file '%v': %w", job.path, err)
	}
	return nil
}

func (self *database) settleFile(file *dataFile) error {
	job := file.store
	if job == nil {
		return nil
	}
	self.storeLocker.Lock()
	for !job.done {
		self.stored.Wait()
	}
	self.storeLocker.Unlock()
	file.store = nil
	if job.err != nil {
		return fmt.Errorf("failed to store data file in the background: %w", job.err)
	}
	file.magic, file.dirty = job.magic, false
	return nil
}

func (self *database) storeSlots() chan *storeSlot {
	if self.slots == nil {
		// NOTE: A slot per cached file packs every file of the cache at once, but no more
		// than the cores can run.
		count := max(min(self.config.CacheFiles, runtime.GOMAXPROCS(0)), 1)
		self.slots = make(chan *storeSlot, count)
		for range count {
			self.slots <- &storeSlot{}
		}
	}
	return self.slots
}

func (self *storeSlot) getEncoder(level string) *zstd.Encoder {
	if self.encoder == nil {
		value, _ := encoderLevel(level)
		self.encoder, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(value),
			zstd.WithEncoderConcurrency(1), zstd.WithZeroFrames(true))
	}
	return self.encoder
}
