package latest

import (
	"fmt"
	"strings"
	"unsafe"
)

const (
	// FieldSize is the size of a field the filters work on.
	FieldSize = KeySize
	// FilterNone packs the records as they are.
	FilterNone = 0
	// FilterColumns turns every field into a column of differences before packing.
	FilterColumns = 1 // NOTE: Every field is a column of differences: all keys, then each field.
	// FilterKeyColumn makes a column of key differences, then the fields record by record.
	FilterKeyColumn = 2 // NOTE: Keys are a column of differences, then the fields record by record.
)

// Filters returns the filters this format knows: FilterNone, FilterColumns and FilterKeyColumn.
func Filters() []int {
	return []int{FilterNone, FilterColumns, FilterKeyColumn}
}

func checkFilter(filter, recordSize int) error {
	switch filter {
	case FilterNone:
		return nil
	case FilterColumns, FilterKeyColumn:
		if recordSize%FieldSize != 0 {
			return fmt.Errorf("filter (%v) needs records of %v-byte fields, not of %v bytes",
				filter, FieldSize, recordSize)
		}
		return nil
	}
	return fmt.Errorf("unsupported filter (%v)", filter)
}

func checkType(name string) error {
	if len(name) > TypeSize {
		return fmt.Errorf("data type '%v' is longer than %v bytes", name, TypeSize)
	} else if strings.IndexByte(name, 0) >= 0 {
		return fmt.Errorf("data type %q has a zero byte", name)
	}
	return nil
}

func makeDataType(name string) [TypeSize]byte {
	var result [TypeSize]byte
	copy(result[:], name)
	return result
}

func typeName(data []byte) string {
	return strings.TrimRight(string(data), "\x00")
}

// NOTE: Both slices hold whole records and start at an 8-byte boundary.
func makeFields(data []byte) []uint64 {
	return unsafe.Slice((*uint64)(unsafe.Pointer(unsafe.SliceData(data))), len(data)/FieldSize)
}

// NOTE: The differences wrap around as unsigned integers, so a float64 field is restored bit
// for bit; close prices differ in the low bits only and give small numbers. Builds without cgo
// use these Go filters; with cgo filter.c does the same about twice as fast.
func encodeFilterGo(filter, fields int, source, target []byte) {
	values, result := makeFields(source), makeFields(target)
	count := len(values) / fields
	switch filter {
	case FilterColumns:
		for field := range fields {
			column, previous := result[field*count:(field+1)*count], uint64(0)
			for index := range column {
				value := values[index*fields+field]
				column[index], previous = value-previous, value
			}
		}
	case FilterKeyColumn:
		keys, rest, previous := result[:count], result[count:], uint64(0)
		for index := range keys {
			value := values[index*fields]
			keys[index], previous = value-previous, value
		}
		if width := fields - 1; width != 0 && count != 0 {
			copy(rest[:width], values[1:fields])
			for index := 1; index < count; index++ {
				record, prior := values[index*fields+1:(index+1)*fields],
					values[(index-1)*fields+1:index*fields]
				row := rest[index*width : (index+1)*width]
				for field := range row {
					row[field] = record[field] - prior[field]
				}
			}
		}
	}
}

func decodeFilterGo(filter, fields int, source, target []byte) {
	values, result := makeFields(source), makeFields(target)
	count := len(values) / fields
	switch filter {
	case FilterColumns:
		for field := range fields {
			column, sum := values[field*count:(field+1)*count], uint64(0)
			for index, value := range column {
				sum += value
				result[index*fields+field] = sum
			}
		}
	case FilterKeyColumn:
		keys, rest, sum := values[:count], values[count:], uint64(0)
		for index, value := range keys {
			sum += value
			result[index*fields] = sum
		}
		if width := fields - 1; width != 0 && count != 0 {
			copy(result[1:fields], rest[:width])
			for index := 1; index < count; index++ {
				record, prior := result[index*fields+1:(index+1)*fields],
					result[(index-1)*fields+1:index*fields]
				row := rest[index*width : (index+1)*width]
				for field := range row {
					record[field] = prior[field] + row[field]
				}
			}
		}
	}
}
