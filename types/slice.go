package types

import (
	"errors"
	"fmt"
	"unsafe"
)

type Slice struct {
	data  []byte
	size  int
	count int
	err   error
}

func MakeSlice[T any](items []T) Slice {
	var item T
	size, count := int(unsafe.Sizeof(item)), len(items)
	if size == 0 {
		return Slice{count: count, err: errors.New("element size is zero")}
	}
	data := unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(items))), size*count)
	return Slice{data: data, size: size, count: count}
}

func MakeRawSlice(data []byte, size int) Slice {
	if size <= 0 {
		return Slice{err: fmt.Errorf("invalid element size (%v)", size)}
	}
	count := len(data) / size
	return Slice{data: data[:size*count], size: size, count: count}
}

func (self Slice) Count() int {
	return self.count
}

func (self Slice) Data() []byte {
	return self.data
}

func (self Slice) Err() error {
	return self.err
}

func (self Slice) Size() int {
	return self.size
}
