//go:build cgo

package latest

/*
#cgo CFLAGS: -std=c11 -O3
#include "filter.h"
*/
import "C"

import "unsafe"

func encodeFilter(filter, fields int, source, target []byte) {
	values, result := fieldPointer(source), fieldPointer(target)
	count, width := C.size_t(len(source)/FieldSize/fields), C.size_t(fields)
	switch filter {
	case FilterColumns:
		C.series_encode_columns(values, result, count, width)
	case FilterKeyColumn:
		C.series_encode_key_column(values, result, count, width)
	}
}

func decodeFilter(filter, fields int, source, target []byte) {
	values, result := fieldPointer(source), fieldPointer(target)
	count, width := C.size_t(len(source)/FieldSize/fields), C.size_t(fields)
	switch filter {
	case FilterColumns:
		C.series_decode_columns(values, result, count, width)
	case FilterKeyColumn:
		C.series_decode_key_column(values, result, count, width)
	}
}

func fieldPointer(data []byte) *C.uint64_t {
	return (*C.uint64_t)(unsafe.Pointer(unsafe.SliceData(data)))
}
