package latest

import (
	"encoding/binary"
	"fmt"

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
	encoders map[string]*zstd.Encoder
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
	job, slots := self.makeStoreJob(file, self.dataPath(file.name)), pool.storeSlots()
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

// NOTE: The buffers of a pack come from the scratch of the pool and go back to it: a slot keeps
// no memory between packs.
func (self *database) packJob(slot *storeSlot, job *storeJob) error {
	records, filtered, packed := job.records, pool.takeScratch(), pool.takeScratch()
	defer func() {
		pool.putScratch(filtered)
		pool.putScratch(packed)
	}()
	if filter := self.config.Filter; filter != FilterNone {
		filtered = resizeBuffer(filtered, self.config.FileSize)
		target := filtered[:len(records)]
		encodeFilter(filter, self.config.RecordSize/FieldSize, records, target)
		records = target
	}
	header := packed[:0]
	header = binary.NativeEndian.AppendUint64(header, job.magic)
	header = binary.NativeEndian.AppendUint64(header, uint64(job.count))
	header = append(header, self.uuid[:]...)
	header = binary.NativeEndian.AppendUint64(header, uint64(self.config.Filter))
	header = append(header, self.dataType[:]...)
	if result, err := self.encodeRecords(slot, job.magic, header, records); err != nil {
		return fmt.Errorf("failed to pack data file '%v': %w", job.path, err)
	} else {
		packed = result
	}
	if err := writeFile(job.path, job.durable, packed); err != nil {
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

// NOTE: The slots are shared by all databases, so a slot keeps an encoder for every zstd level.
func (self *storeSlot) getEncoder(level string) *zstd.Encoder {
	result, ok := self.encoders[level]
	if !ok {
		value, _ := encoderLevel(level)
		result, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(value),
			zstd.WithEncoderConcurrency(1), zstd.WithZeroFrames(true))
		if self.encoders == nil {
			self.encoders = make(map[string]*zstd.Encoder)
		}
		self.encoders[level] = result
	}
	return result
}
