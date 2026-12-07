//go:build !cgo

package latest

func encodeFilter(filter, fields int, source, target []byte) {
	encodeFilterGo(filter, fields, source, target)
}

func decodeFilter(filter, fields int, source, target []byte) {
	decodeFilterGo(filter, fields, source, target)
}
