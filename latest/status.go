package latest

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

type statusTask struct {
	done   chan struct{}
	result Status
	err    error
}

func (self *database) Status() (Status, error) {
	result, err := self.awaitStatus()
	if self.report(err) != nil {
		return Status{}, fmt.Errorf("series.Status failed: %w", err)
	}
	return result, nil
}

func (self *database) awaitStatus() (Status, error) {
	// NOTE: Callers that arrive during a pass share its result, so the files are read once.
	self.statusLocker.Lock()
	task := self.statusTask
	if task == nil && self.statusHalt == nil {
		self.statusLocker.Unlock()
		return Status{}, errors.New("database is closed")
	} else if task == nil {
		task = &statusTask{done: make(chan struct{})}
		halt := self.statusHalt
		self.statusTask = task
		self.statusGroup.Go(func() { self.runStatus(task, halt) })
	}
	self.statusLocker.Unlock()
	<-task.done
	return task.result, task.err
}

func (self *database) collectStatus(halt <-chan struct{}) (Status, error) {
	// NOTE: Only the directory and the file headers are read and no lock of the database is
	// taken, so files that change during the pass make the result approximate.
	result := Status{Path: self.path}
	entries, err := os.ReadDir(self.path)
	if err != nil {
		return Status{}, fmt.Errorf("failed to read directory '%v': %w", self.path, err)
	}
	var header [HeaderSize]byte
	for _, entry := range entries {
		select {
		case <-halt:
			return Status{}, errors.New("database is closed")
		default:
		}
		if _, ok := parseFileName(entry.Name()); ok && entry.Type().IsRegular() {
			self.countFile(filepath.Join(self.path, entry.Name()), header[:], &result)
		}
	}
	result.DataSize = result.Records * int64(self.config.RecordSize)
	if info, err := os.Stat(self.path); err == nil && result.Files == 0 {
		result.Modified = info.ModTime()
	}
	return result, nil
}

func (self *database) countFile(path string, header []byte, result *Status) {
	// NOTE: A file may vanish or change between the listing and the read, it is skipped then.
	handle, err := os.Open(path)
	if err != nil {
		result.Skipped++
		return
	}
	defer handle.Close()
	info, err := handle.Stat()
	if err != nil {
		result.Skipped++
		return
	}
	var magic, count uint64
	if length, err := handle.ReadAt(header, 0); err != nil && !errors.Is(err, io.EOF) {
		result.Skipped++
		return
	} else if length == len(header) {
		magic = binary.NativeEndian.Uint64(header)
		count = binary.NativeEndian.Uint64(header[CountOffset:])
	}
	if magic == 0 {
		// NOTE: A file without a header was created a moment ago and holds no records yet.
		count = 0
	} else if !bytes.Equal(header[UUIDOffset:FilterOffset], self.uuid[:]) ||
		!bytes.Equal(header[TypeOffset:], self.dataType[:]) ||
		(magic != HeaderMagic && !packedMagic(magic)) || count > uint64(self.capacity()) {
		result.Skipped++
		return
	}
	if packedMagic(magic) {
		result.Packed++
	}
	result.Files++
	result.Records += int64(count)
	result.FileSize += info.Size()
	result.DiskSize += diskSize(info)
	if modified := info.ModTime(); modified.After(result.Modified) {
		result.Modified = modified
	}
}

func (self *database) runStatus(task *statusTask, halt <-chan struct{}) {
	task.result, task.err = self.collectStatus(halt)
	self.statusLocker.Lock()
	self.statusTask = nil
	self.statusLocker.Unlock()
	close(task.done)
}

func (self *database) stopStatus() {
	self.statusLocker.Lock()
	if self.statusHalt != nil {
		close(self.statusHalt)
		self.statusHalt = nil
	}
	self.statusLocker.Unlock()
	self.statusGroup.Wait()
}
