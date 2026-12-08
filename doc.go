// Package series is an embedded database for fixed-size records ordered by a 64-bit key:
// market ticks, candles, sensor samples, log events. A database is a folder of memory-mapped
// files. Reads and writes do not allocate, full files can be packed with misa77, S2 or zstd in
// the background, and an optional journal survives crashes.
//
// # Opening a database
//
// [New] creates or opens the database in a folder and returns it with a [FreeFunc] that closes
// it. The FreeFunc is never nil, so it may be deferred before the error check:
//
//	type tick struct {
//		Time uint64
//		Ask  float64
//		Bid  float64
//	}
//
//	config := series.DefaultConfig()
//	config.RecordSize = int(unsafe.Sizeof(tick{}))
//	database, freeFunc, err := series.New("ticks", series.ModeReadWrite|series.ModeCreate, config)
//	defer freeFunc()
//	if err != nil {
//		return err
//	}
//	if err = database.Write(series.MakeSlice([]tick{{1, 1.5, 1.4}, {2, 1.6, 1.5}})); err != nil {
//		return err
//	}
//	target := make([]tick, 16)
//	count, err := database.Read(0, series.MakeSlice(target))
//
// # Records and keys
//
// A record is any fixed-size value without pointers. Its first 8 bytes are the key, a native
// uint64, for example a timestamp in microseconds. [Config.RecordSize] must equal the size of
// the Go type. Keys in one Write must grow strictly; keys 0 and ^uint64(0) are reserved. A
// record with a stored key replaces it, and records may go before, between or after the
// stored ones. Read fills a [Slice] with the records whose keys are greater than or equal to
// a key; [MakeSlice] views a []T as bytes without copying.
//
// # Compression
//
// Full data files are packed in the background ([Config.Compression]) with misa77ec, misa77, S2
// or zstd. A file that fills up at the end of the database is packed at once, while the next one
// fills; several files are packed in parallel, up to the number of cores for all databases of
// the process together. A write into a file that is being packed waits for it. Each codec has
// its own levels, from the fastest to the smallest ([Levels]):
//
//   - misa77ec: fastest, better, best, misa77 levels 11, 12 and 13 (LZ and Huffman codes);
//   - misa77: fastest, default, better, best, misa77 levels 1, 3, 5 and 6 (pure LZ);
//   - s2: fastest, better, best;
//   - zstd: fastest, default, better, best, about zstd levels 1, 3, 7 and 11.
//
// The default codec is misa77ec at [LevelBest]. An empty [Config.CompressionLevel] means
// [LevelBest] for misa77 and misa77ec and [LevelFastest] for S2 and zstd.
//
// misa77 (C++, MIT license) is built in with cgo; without cgo the default codec is S2 and a
// data file packed with misa77 cannot be read. It packs slowly and unpacks fastest: in
// databases of real market data with filter 1, misa77ec at its best level packed ticks
// 11.1 times and candles 12.3 times and read them at 3.1–3.9 GB/s, while S2 at its fastest
// level packed 4.4–5.5 times at 1.7–2.3 GB/s and zstd at its best level 7.9–9.7 times at
// 1.2 GB/s. The best levels of misa77 pack 3–5 MB/s. The README of the module has the whole
// table and the report of the measurements.
//
// # Filters
//
// A filter rearranges the records of a file before it is packed ([Config.Filter], [Filters]).
// [FilterColumns] turns every 8-byte field into a column of differences from the value
// before; [FilterKeyColumn] makes a column of key differences and keeps the other fields
// record by record. Close prices differ in a few low bits only, so the codec finds more
// repeats: market ticks packed 1.5–1.8 times smaller than without a filter. Unpacking restores
// every record bit for bit.
//
// # Formats
//
// series.toml names the format of a database. [New] opens it with the engine of its format:
// package latest for [CurrentVersion] and frozen packages such as v5 for older formats, down
// to [OldestVersion]. New databases are always created in the current format.
//
// # Concurrency
//
// One owner at a time: [New] takes an exclusive lock on series.lock, and a second New on the
// same folder fails, in this process or another one. Inside the owner a [Database] and a
// [Batch] are safe for concurrent use: reads run in parallel, writes are serialized.
//
// # Memory
//
// The open databases of a process share one pool of memory. Each keeps up to [Config.CacheFiles]
// unpacked files; the pool caps them all together at [SetMemoryLimit], 1 GiB by default
// ([DefaultMemoryLimit]). Over the limit every database keeps its part of it, in proportion to
// its cache, but at least two files, and reads ahead less. The limit is soft: a read never waits
// for memory, the database that reads gives back its oldest files at once and the others in the
// background. Free buffers, buffers of packed files and the packing slots are shared as well and
// go back when the last database closes. [Memory] tells what the pool holds.
package series
