#ifndef GO_SERIES_MISA77_BINDING_H
#define GO_SERIES_MISA77_BINDING_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

uint64_t misa77_binding_bound(uint64_t size, int level);
uint64_t misa77_binding_compress(const uint8_t* source, uint64_t size, uint8_t* target,
	uint64_t capacity, int level);
uint64_t misa77_binding_size(const uint8_t* source);
uint64_t misa77_binding_decompress(const uint8_t* source, uint64_t size, uint8_t* target,
	uint64_t capacity);

#ifdef __cplusplus
}
#endif

#endif
