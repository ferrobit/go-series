#ifndef GO_SERIES_FILTER_H
#define GO_SERIES_FILTER_H

#include <stddef.h>
#include <stdint.h>

void series_encode_columns(const uint64_t* values, uint64_t* result, size_t count, size_t fields);
void series_decode_columns(const uint64_t* values, uint64_t* result, size_t count, size_t fields);
void series_encode_key_column(const uint64_t* values, uint64_t* result, size_t count,
	size_t fields);
void series_decode_key_column(const uint64_t* values, uint64_t* result, size_t count,
	size_t fields);

#endif
