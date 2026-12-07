//go:build cgo

#include "binding.h"
#include "misa77/misa77.h"

extern "C" uint64_t misa77_binding_bound(uint64_t size, int level) {
	return misa77::compress_bound(size, misa77::config(static_cast<int8_t>(level)));
}

extern "C" uint64_t misa77_binding_compress(const uint8_t* source, uint64_t size, uint8_t* target,
	uint64_t capacity, int level) {
	return misa77::compress(source, size, target, capacity,
		misa77::config(static_cast<int8_t>(level)));
}

extern "C" uint64_t misa77_binding_size(const uint8_t* source) {
	return misa77::decompressed_size(source);
}

extern "C" uint64_t misa77_binding_decompress(const uint8_t* source, uint64_t size,
	uint8_t* target, uint64_t capacity) {
	return misa77::decompress(source, size, target, capacity);
}
