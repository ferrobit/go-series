//go:build unix

package latest

import (
	"fmt"
	"os"
	"syscall"
	"unsafe"
)

func mapFile(file *os.File, size int, writable bool) ([]byte, FreeFunc, error) {
	protection := syscall.PROT_READ
	if writable {
		protection |= syscall.PROT_WRITE
	}
	data, err := syscall.Mmap(int(file.Fd()), 0, size, protection, syscall.MAP_SHARED)
	if err != nil {
		return nil, NilFreeFunc, fmt.Errorf("failed to map file '%v': %w", file.Name(), err)
	}
	return data, func() { _ = syscall.Munmap(data) }, nil
}

func lockFile(file *os.File) error {
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("failed to lock file '%v': %w", file.Name(), err)
	}
	return nil
}

func syncPath(path string) error {
	handle, err := os.Open(path)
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
	} else if _, _, errno := syscall.Syscall(syscall.SYS_MSYNC,
		uintptr(unsafe.Pointer(unsafe.SliceData(data))), uintptr(len(data)),
		syscall.MS_SYNC); errno != 0 {
		return fmt.Errorf("failed to msync %v bytes: %w", len(data), errno)
	}
	return nil
}

func diskSize(info os.FileInfo) int64 {
	// NOTE: Stat counts 512-byte blocks whatever the block size of the file system is.
	if stat, ok := info.Sys().(*syscall.Stat_t); ok {
		return int64(stat.Blocks) * 512
	}
	return info.Size()
}

func adviseData(data []byte) {
	// NOTE: The hint is advisory; a failed madvise only loses the read-ahead.
	_ = syscall.Madvise(data, syscall.MADV_WILLNEED)
}
