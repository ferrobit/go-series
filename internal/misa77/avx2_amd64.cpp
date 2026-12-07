//go:build cgo

// NOTE: Go gives every C++ file of a package the same flags, so AVX2 is switched on here for this
// file only, as -mavx2 does for target_avx2.cpp upstream. The code goes into its own namespace:
// inline functions shared with the SSE2 file get their own AVX2 copies, so the linker cannot
// pick an AVX2 copy for the SSE2 path. Standard headers come first and stay plain x86-64 code.
#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <exception>
#include <immintrin.h>
#include <limits>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>
#include <vector>

#include "misa77/misa77.h"

#if defined(__clang__)
#pragma clang attribute push(__attribute__((target("avx2"))), apply_to = function)
#else
#pragma GCC push_options
#pragma GCC target("avx2")
#endif

namespace misa77_avx2 {
namespace misa77 {
using ::misa77::compress;
using ::misa77::compress_bound;
using ::misa77::config;
using ::misa77::decompress;
using ::misa77::decompressed_buffer_bound;
using ::misa77::decompressed_size;
using ::misa77::max_src_size;
}
#include "upstream/src/isa/target_avx2.cpp"
}

#if defined(__clang__)
#pragma clang attribute pop
#else
#pragma GCC pop_options
#endif

namespace misa77 {
uint64_t compress_avx2(const uint8_t* __restrict src, uint64_t src_size, uint8_t* __restrict dst,
	uint64_t dst_cap, config cfg) {
	return misa77_avx2::misa77::compress_avx2(src, src_size, dst, dst_cap, cfg);
}

uint64_t decompress_avx2(const uint8_t* __restrict src, uint64_t src_size,
	uint8_t* __restrict dst, uint64_t dst_cap) {
	return misa77_avx2::misa77::decompress_avx2(src, src_size, dst, dst_cap);
}
}
