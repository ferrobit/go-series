package latest

import (
	"fmt"
	"os"
	"syscall"
	"unsafe"
)

const (
	lockfileFailImmediately = 0x00000001
	lockfileExclusiveLock   = 0x00000002
)

var procLockFileEx = syscall.NewLazyDLL("kernel32.dll").NewProc("LockFileEx")

func mapFile(file *os.File, size int, writable bool) ([]byte, FreeFunc, error) {
	if size == 0 {
		return nil, NilFreeFunc, fmt.Errorf("failed to map empty file '%v'", file.Name())
	}
	protection, access := uint32(syscall.PAGE_READONLY), uint32(syscall.FILE_MAP_READ)
	if writable {
		protection, access = syscall.PAGE_READWRITE, syscall.FILE_MAP_WRITE
	}
	mapping, err := syscall.CreateFileMapping(syscall.Handle(file.Fd()), nil, protection,
		uint32(uint64(size)>>32), uint32(size), nil)
	if err != nil {
		return nil, NilFreeFunc, fmt.Errorf("failed to create mapping for file '%v': %w",
			file.Name(), err)
	}
	defer syscall.CloseHandle(mapping)
	address, err := syscall.MapViewOfFile(mapping, access, 0, 0, uintptr(size))
	if err != nil {
		return nil, NilFreeFunc, fmt.Errorf("failed to map file '%v': %w", file.Name(), err)
	}
	data := unsafe.Slice((*byte)(unsafe.Add(nil, address)), size)
	return data, func() { _ = syscall.UnmapViewOfFile(address) }, nil
}

func lockFile(file *os.File) error {
	var overlapped syscall.Overlapped
	if result, _, err := procLockFileEx.Call(file.Fd(),
		lockfileExclusiveLock|lockfileFailImmediately, 0, 1, 0,
		uintptr(unsafe.Pointer(&overlapped))); result == 0 {
		return fmt.Errorf("failed to lock file '%v': %w", file.Name(), err)
	}
	return nil
}

func syncPath(path string) error {
	// NOTE: Windows cannot flush directories and flushes files only through writable handles.
	if info, err := os.Stat(path); err != nil {
		return fmt.Errorf("failed to stat '%v': %w", path, err)
	} else if info.IsDir() {
		return nil
	}
	handle, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("failed to open '%v': %w", path, err)
	}
	defer handle.Close()
	if err = handle.Sync(); err != nil {
		return fmt.Errorf("failed to sync '%v': %w", path, err)
	}
	return nil
}

func syncData(data []byte) error {
	if len(data) == 0 {
		return nil
	} else if err := syscall.FlushViewOfFile(uintptr(unsafe.Pointer(unsafe.SliceData(data))),
		uintptr(len(data))); err != nil {
		return fmt.Errorf("failed to flush %v bytes: %w", len(data), err)
	}
	return nil
}

func diskSize(info os.FileInfo) int64 {
	return info.Size()
}

func adviseData(data []byte) {
}
