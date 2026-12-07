//go:build !cgo

package misa77

import "errors"

// Available reports whether the codec is built in: true with cgo, false without it.
const Available = false

// Bound fails without cgo.
func Bound(size, level int) (int, error) {
	return 0, errors.New("misa77 needs cgo")
}

// Compress fails without cgo.
func Compress(target, source []byte, level int) ([]byte, error) {
	return nil, errors.New("misa77 needs cgo")
}

// Decompress fails without cgo.
func Decompress(target, source []byte) ([]byte, error) {
	return nil, errors.New("misa77 needs cgo")
}

// DecompressedSize fails without cgo.
func DecompressedSize(source []byte) (int, error) {
	return 0, errors.New("misa77 needs cgo")
}
