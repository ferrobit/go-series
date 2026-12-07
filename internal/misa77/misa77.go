//go:build cgo

package misa77

/*
#cgo CXXFLAGS: -std=c++20 -O3 -DNDEBUG -fomit-frame-pointer
#cgo CXXFLAGS: -I${SRCDIR}/upstream/include -I${SRCDIR}/upstream/src
#cgo linux,amd64 CXXFLAGS: -DMISA77_ASM_KERNELS=1
#cgo linux,arm64 CXXFLAGS: -DMISA77_ASM_KERNELS=1
#cgo !windows LDFLAGS: -static-libstdc++
#cgo windows LDFLAGS: -static
#include "binding.h"
*/
import "C"

import (
	"errors"
	"fmt"
	"unsafe"
)

// Available reports whether the codec is built in: true with cgo, false without it.
const Available = true

// Bound returns the largest compressed size of size bytes at level, the length Compress needs
// in its target.
func Bound(size, level int) (int, error) {
	if err := checkLevel(level); err != nil {
		return 0, err
	} else if size < 0 || size > maxSize {
		return 0, fmt.Errorf("invalid size (%v)", size)
	}
	return int(C.misa77_binding_bound(C.uint64_t(size), C.int(level))), nil
}

// Compress packs source at level into target and returns the packed part of target. target
// must be at least Bound(len(source), level) bytes long.
func Compress(target, source []byte, level int) ([]byte, error) {
	bound, err := Bound(len(source), level)
	if err != nil {
		return nil, err
	} else if len(target) < bound {
		return nil, fmt.Errorf("target (%v bytes) is shorter than bound (%v)", len(target),
			bound)
	} else if size := C.misa77_binding_compress(pointer(source), C.uint64_t(len(source)),
		pointer(target), C.uint64_t(len(target)), C.int(level)); size == 0 {
		return nil, fmt.Errorf("failed to compress %v bytes at level (%v)", len(source), level)
	} else {
		return target[:size], nil
	}
}

// Decompress unpacks source, packed by Compress at any level, into target and returns the
// unpacked part of target. target must hold DecompressedSize(source) bytes. A damaged source
// gives an error, never a read or write outside the slices.
func Decompress(target, source []byte) ([]byte, error) {
	if size, err := DecompressedSize(source); err != nil {
		return nil, err
	} else if size > len(target) {
		return nil, fmt.Errorf("decompressed size (%v) exceeds target (%v bytes)", size,
			len(target))
	} else if result := C.misa77_binding_decompress(pointer(source), C.uint64_t(len(source)),
		pointer(target), C.uint64_t(size)); result != C.uint64_t(size) {
		return nil, errors.New("corrupt compressed data")
	} else {
		return target[:size], nil
	}
}

// DecompressedSize returns the size of the data packed in source, read from its header.
func DecompressedSize(source []byte) (int, error) {
	if len(source) < 8 {
		return 0, fmt.Errorf("compressed data is too short (%v bytes)", len(source))
	} else if size := C.misa77_binding_size(pointer(source)); size > C.uint64_t(maxSize) {
		return 0, fmt.Errorf("decompressed size (%v) is too large", size)
	} else {
		return int(size), nil
	}
}

func pointer(data []byte) *C.uint8_t {
	return (*C.uint8_t)(unsafe.Pointer(unsafe.SliceData(data)))
}
