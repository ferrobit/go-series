//go:build cgo

#include "filter.h"

#define SERIES_FIELDS 8

// NOTE: Every function takes the number of fields as a constant in its inlined copies, so the
// running sums of a record stay in registers and both sides are walked once, record by record.
static inline __attribute__((always_inline)) void encode_columns(const uint64_t* restrict values,
	uint64_t* restrict result, size_t count, const size_t fields) {
	uint64_t previous[SERIES_FIELDS] = {0};
	for (size_t index = 0; index < count; index++) {
		const uint64_t* record = values + index * fields;
		for (size_t field = 0; field < fields; field++) {
			result[field * count + index] = record[field] - previous[field];
			previous[field] = record[field];
		}
	}
}

static inline __attribute__((always_inline)) void decode_columns(const uint64_t* restrict values,
	uint64_t* restrict result, size_t count, const size_t fields) {
	uint64_t sum[SERIES_FIELDS] = {0};
	for (size_t index = 0; index < count; index++) {
		uint64_t* record = result + index * fields;
		for (size_t field = 0; field < fields; field++) {
			sum[field] += values[field * count + index];
			record[field] = sum[field];
		}
	}
}

static inline __attribute__((always_inline)) void encode_key_column(
	const uint64_t* restrict values, uint64_t* restrict result, size_t count,
	const size_t fields) {
	uint64_t previous[SERIES_FIELDS] = {0};
	uint64_t* rest = result + count;
	const size_t width = fields - 1;
	for (size_t index = 0; index < count; index++) {
		const uint64_t* record = values + index * fields;
		uint64_t* row = rest + index * width;
		result[index] = record[0] - previous[0];
		previous[0] = record[0];
		for (size_t field = 1; field < fields; field++) {
			row[field - 1] = record[field] - previous[field];
			previous[field] = record[field];
		}
	}
}

static inline __attribute__((always_inline)) void decode_key_column(
	const uint64_t* restrict values, uint64_t* restrict result, size_t count,
	const size_t fields) {
	uint64_t sum[SERIES_FIELDS] = {0};
	const uint64_t* rest = values + count;
	const size_t width = fields - 1;
	for (size_t index = 0; index < count; index++) {
		uint64_t* record = result + index * fields;
		const uint64_t* row = rest + index * width;
		sum[0] += values[index];
		record[0] = sum[0];
		for (size_t field = 1; field < fields; field++) {
			sum[field] += row[field - 1];
			record[field] = sum[field];
		}
	}
}

static void encode_columns_wide(const uint64_t* restrict values, uint64_t* restrict result,
	size_t count, size_t fields) {
	for (size_t field = 0; field < fields; field++) {
		uint64_t* column = result + field * count;
		uint64_t previous = 0;
		for (size_t index = 0; index < count; index++) {
			const uint64_t value = values[index * fields + field];
			column[index] = value - previous;
			previous = value;
		}
	}
}

static void decode_columns_wide(const uint64_t* restrict values, uint64_t* restrict result,
	size_t count, size_t fields) {
	for (size_t field = 0; field < fields; field++) {
		const uint64_t* column = values + field * count;
		uint64_t sum = 0;
		for (size_t index = 0; index < count; index++) {
			sum += column[index];
			result[index * fields + field] = sum;
		}
	}
}

static void encode_key_column_wide(const uint64_t* restrict values, uint64_t* restrict result,
	size_t count, size_t fields) {
	const size_t width = fields - 1;
	uint64_t previous = 0;
	for (size_t index = 0; index < count; index++) {
		const uint64_t value = values[index * fields];
		result[index] = value - previous;
		previous = value;
	}
	uint64_t* rest = result + count;
	for (size_t index = 0; index < count; index++) {
		const uint64_t* record = values + index * fields + 1;
		uint64_t* row = rest + index * width;
		for (size_t field = 0; field < width; field++) {
			row[field] = index == 0 ? record[field] : record[field] - record[field - fields];
		}
	}
}

static void decode_key_column_wide(const uint64_t* restrict values, uint64_t* restrict result,
	size_t count, size_t fields) {
	const size_t width = fields - 1;
	uint64_t sum = 0;
	for (size_t index = 0; index < count; index++) {
		sum += values[index];
		result[index * fields] = sum;
	}
	const uint64_t* rest = values + count;
	for (size_t index = 0; index < count; index++) {
		uint64_t* record = result + index * fields + 1;
		const uint64_t* row = rest + index * width;
		for (size_t field = 0; field < width; field++) {
			record[field] = index == 0 ? row[field] : record[field - fields] + row[field];
		}
	}
}

#define SERIES_DISPATCH(name, values, result, count, fields) \
	switch (fields) { \
	case 1: name(values, result, count, 1); break; \
	case 2: name(values, result, count, 2); break; \
	case 3: name(values, result, count, 3); break; \
	case 4: name(values, result, count, 4); break; \
	case 5: name(values, result, count, 5); break; \
	case 6: name(values, result, count, 6); break; \
	case 7: name(values, result, count, 7); break; \
	case 8: name(values, result, count, 8); break; \
	default: name##_wide(values, result, count, fields); break; \
	}

void series_encode_columns(const uint64_t* values, uint64_t* result, size_t count, size_t fields) {
	SERIES_DISPATCH(encode_columns, values, result, count, fields)
}

void series_decode_columns(const uint64_t* values, uint64_t* result, size_t count, size_t fields) {
	SERIES_DISPATCH(decode_columns, values, result, count, fields)
}

void series_encode_key_column(const uint64_t* values, uint64_t* result, size_t count,
	size_t fields) {
	SERIES_DISPATCH(encode_key_column, values, result, count, fields)
}

void series_decode_key_column(const uint64_t* values, uint64_t* result, size_t count,
	size_t fields) {
	SERIES_DISPATCH(decode_key_column, values, result, count, fields)
}
