package types

import (
	"errors"
	"fmt"
	"unsafe"
)

// Slice is a view of records as bytes: the data, the size of one record and their count. It
// carries an error of its constructor, which Read and Write return. Make one with [MakeSlice]
// or [MakeRawSlice]; the zero Slice holds no records.
type Slice struct {
	data  []byte
	size  int
	count int
	err   error
}

// MakeSlice views items as bytes without copying. T must be a fixed-size type without
// pointers whose first 8 bytes are the key, and its size must equal [Config.RecordSize].
func MakeSlice[T any](items []T) Slice {
	var item T
	size, count := int(unsafe.Sizeof(item)), len(items)
	if size == 0 {
		return Slice{count: count, err: errors.New("element size is zero")}
	}
	data := unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(items))), size*count)
	return Slice{data: data, size: size, count: count}
}

// MakeRawSlice views data as records of size bytes; a tail shorter than one record is left
// out.
func MakeRawSlice(data []byte, size int) Slice {
	if size <= 0 {
		return Slice{err: fmt.Errorf("invalid element size (%v)", size)}
	}
	count := len(data) / size
	return Slice{data: data[:size*count], size: size, count: count}
}

// Count returns the number of records.
func (self Slice) Count() int {
	return self.count
}

// Data returns the bytes of the records.
func (self Slice) Data() []byte {
	return self.data
}

// Err returns the error of the constructor, such as a zero element size.
func (self Slice) Err() error {
	return self.err
}

// Size returns the size of one record in bytes.
func (self Slice) Size() int {
	return self.size
}
