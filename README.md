<p align="center">
  <img src="docs/logo.png" alt="go-series logo" width="460">
</p>

# go-series — time series storage for Go

[![Go Reference][badge]][reference]

[badge]: https://pkg.go.dev/badge/github.com/ferrobit/go-series.svg
[reference]: https://pkg.go.dev/github.com/ferrobit/go-series

An embedded database for fixed-size records ordered by a 64-bit key: market ticks, candles,
sensor samples, log events. A database is a folder of memory-mapped files. Reads and writes do
not allocate, full files can be packed with misa77, S2 or zstd, and an optional journal survives
crashes.

- Records of any fixed-size Go struct, written and read as slices, without encoding.
- Inserts and overwrites anywhere in the key range, not only appends.
- Zero allocations in `Read`, `Write` and batches of raw files.
- misa77, S2 or zstd packing of full files in the background, prefetch of the next files on
  reads. misa77ec (C++ through cgo) packs market data 11–12 times and reads it up to twice as
  fast as S2.
- Filters that turn records into columns of differences before packing: ticks pack 1.4 to 2
  times smaller.
- Optional write-ahead journal with crash recovery.
- A versioned format: `New` opens each database with the engine of its format.

## Installation
```sh
go get github.com/ferrobit/go-series
```
The import path is `github.com/ferrobit/go-series`, the package name is `series`. Go 1.25+.

The default codec misa77 is C++ and needs cgo with a C++20 compiler (tested with GCC 13 and 16,
Clang 18 and 23; MinGW-w64 GCC for Windows: set `CXX=x86_64-w64-mingw32-g++` next to `CC`).
Without cgo the default codec is S2 and files packed with misa77 cannot be read.

## Example
```go
package main

import (
	"fmt"
	"unsafe"

	"github.com/ferrobit/go-series"
)

type tick struct {
	Time uint64
	Ask  float64
	Bid  float64
}

func main() {
	config := series.DefaultConfig()
	config.RecordSize = int(unsafe.Sizeof(tick{}))
	database, freeFunc, err := series.New("ticks", series.ModeReadWrite|series.ModeCreate, config)
	defer freeFunc()
	if err != nil {
		panic(err)
	}
	if err = database.Write(series.MakeSlice([]tick{{1, 1.5, 1.4}, {2, 1.6, 1.5}})); err != nil {
		panic(err)
	}
	target := make([]tick, 16)
	count, err := database.Read(0, series.MakeSlice(target))
	fmt.Println(count, target[:count], err)
}
```
Output:
```
2 [{1 1.5 1.4} {2 1.6 1.5}] <nil>
```
`freeFunc` is never `nil`: on an error it is an empty function, so `defer freeFunc()` may come
before the error check.

## Records and keys
- A record is any fixed-size value without pointers. Its first 8 bytes are the key, a native
  `uint64` (for example, a timestamp in microseconds). `Config.RecordSize` must equal the size
  of the Go type; `MakeSlice` checks it on every call.
- Keys in one `Write` must grow strictly. Key `0` and key `^uint64(0)` are reserved.
- A record with an existing key replaces the stored one. Records may go before, between or after
  the stored ones; an insert into the middle rewrites only the files it touches.
- `Read(key, target)` fills `target` with the records whose keys are `>= key`, in key order, and
  returns their count. Read the next page from the last key plus one.
- `MakeSlice` views a `[]T` as bytes without copying; `MakeRawSlice(data, size)` wraps a byte
  buffer of records.

## API
| Function or method | Description |
|---|---|
| `New(path, mode, config) (Database, FreeFunc, error)` | Creates or opens a database folder. |
| `Write(source Slice) error` | Writes records, keys strictly growing. |
| `Read(key uint64, target Slice) (int, error)` | Reads records with keys `>= key`. |
| `NewBatch() (Batch, FreeFunc, error)` | A write buffer for many small writes. |
| `WriteBatch(batch, source)` | Writes through a batch. |
| `ReadBatch(batch, key, target)` | Reads after flushing the batch. |
| `Batch.Flush() error` | Writes the buffered records now. |
| `Sync() error` | Flushes data files to disk (or checkpoints the journal). |
| `Compact() error` | Merges runs of half-empty data files now; also done in the background. |
| `Check() error` | Verifies headers, record counts and key order of every file. |
| `Status() (Status, error)` | Files, records, data/file/disk sizes, last change. Never blocks. |
| `Config() Config` | The effective configuration. |
| `Free()` | Flushes, stops the background work and unlocks the database. |
| `DefaultConfig()`, `ValidateConfig(config)` | The recommended configuration and its check. |
| `Compressions()`, `DefaultCompression()` | The known codecs and the one `default` stands for. |
| `Levels(compression)` | Levels of a codec from the fastest to the smallest. |
| `DefaultLevel(compression)` | The level an empty `CompressionLevel` means for a codec. |
| `Benchmark(ctx, path, options, progressFunc)` | Picks the fastest configuration for this disk. |
| `SetMemoryLimit(limit)`, `Memory()` | The memory limit of all open databases and what they hold. |

### Modes
| Mode | Meaning |
|---|---|
| `ModeReadOnly` | Reads only; a write fails. |
| `ModeWriteOnly` | Writes only; a read fails. |
| `ModeReadWrite` | Reads and writes. |
| `ModeCreate` | Creates the database if it does not exist (`RecordSize` is required). |
| `ModeExclusive` | With `ModeCreate`: fails if the database exists. |
| `ModeTruncate` | Removes all records on open. |

### Configuration
| Field | Default | Meaning |
|---|---|---|
| `RecordSize` | — | Size of one record in bytes. Stored; `0` on open takes the stored one. |
| `Type` | — | Name of the data type, up to 16 bytes (`ticks`). Stored; empty on open takes it. |
| `Filter` | `0` | Filter of packed files: `0` none, `1` columns, `2` key column. Stored. |
| `FileSize` | 2 MiB | Size of one data file. Stored. |
| `Compression` | `misa77ec` | `none`, `s2`, `zstd`, `misa77` or `misa77ec`; `s2` without cgo. |
| `CompressionLevel` | by codec | A level of the codec (below); `best` for misa77, `fastest` else. |
| `CompressionDelay` | 5 s | A changed file is packed and stored after this delay. |
| `CacheFiles` | 16 | Unpacked files kept in memory, within the memory limit of all databases. |
| `Prefetch` | auto (`-1`) | Files unpacked ahead of a sequential read; `0` is off. |
| `BatchSize` | file size | Bytes in a batch before a background flush. |
| `BatchCount` | — | Records in a batch before a background flush. |
| `BatchTimeout` | 1 s | Time of a batch before a background flush. |
| `Journal` | `none` | `sync` writes every change to a journal first. |
| `JournalSize` | 64 MiB | The journal is checkpointed at this size. |
| `UUID`, `Provider`, `Symbol` | — | Identity and free-form labels stored in `series.toml`. |
| `Log` | none | A `Logger` (`Debug`, `Error`, `Info`, `Warn`) for warnings and background errors. |

### Compression levels
| Codec | Levels | Meaning |
|---|---|---|
| `misa77ec` | `fastest`, `better`, `best` | misa77 levels 11, 12 and 13 (LZ and Huffman codes) |
| `misa77` | `fastest`, `default`, `better`, `best` | misa77 levels 1, 3, 5 and 6 (pure LZ) |
| `s2` | `fastest`, `better`, `best` | `Encode`, `EncodeBetter`, `EncodeBest` |
| `zstd` | `fastest`, `default`, `better`, `best` | about zstd levels 1, 3, 7 and 11 |

A higher level packs smaller and writes slower; reading speed hardly depends on it. Data files do
not name the level: a new level applies to files packed from then on, old files stay readable.

#### Speeds
Measured 2026-12-07 on real data with filter `1` and files of 2 MiB: two months of USDJPY ticks
(24-byte records, 10.6 M and 8.9 M ticks) and a year of EURUSD M1 candles (64-byte records,
370 k). Speeds are MB of records per second; reading is from a warm page cache, median of three
passes. Runs differ by up to 30%.

| Codec | Level | Ticks | Candles | Packing, MB/s | Unpacking, MB/s |
|---|---|---:|---:|---:|---:|
| `s2` | `fastest` | 4.3x | 5.5x | 590–840 | 1570–1810 |
| `s2` | `better` | 4.4x | 5.5x | 550–670 | 1210–1750 |
| `s2` | `best` | 5.3x | 5.9x | 44–49 | 1470–1670 |
| `zstd` | `fastest` | 6.2x | 7.8x | 320–390 | 960–1090 |
| `zstd` | `default` | 7.3x | 8.2x | 270–300 | 800–880 |
| `zstd` | `better` | 6.7x | 8.4x | 240–305 | 855–930 |
| `zstd` | `best` | 7.8x | 9.7x | 85–94 | 1030–1360 |
| `misa77ec` | `fastest` | 9.5x | 10.9x | 87–106 | 2815–3259 |
| `misa77ec` | `better` | 10.0x | 11.5x | 12–19 | 3007–3121 |
| `misa77ec` | `best` | 11.1x | 12.3x | 3–4 | 3112–3900 |
| `misa77` | `fastest` | 4.1x | 4.5x | 532–600 | 2738–3394 |
| `misa77` | `default` | 4.8x | 4.4x | 228–264 | 2855–2959 |
| `misa77` | `better` | 6.4x | 6.1x | 27–30 | 3470–4605 |
| `misa77` | `best` | 7.4x | 8.1x | 4–5 | 2681–4219 |

- Unpacking does not depend on the level: S2 reads 1.2–1.8 GB/s, zstd 0.8–1.4 GB/s at every level.
  A higher level is often read even faster, since there are fewer bytes to unpack.
- Packing does: `best` of S2 writes 12–18 times slower than `fastest`, `best` of zstd about three
  times slower than `default`. `better` of zstd costs little but packs ticks worse than `default`.
- S2 unpacks 1.1–2 times faster than zstd, zstd packs 1.4–1.7 times smaller.
- S2 and zstd are pure Go (`klauspost/compress`, no cgo); the decoders have assembly for amd64
  and arm64.
- The misa77 rows are from a later run on a month of EURUSD ticks (6.5 M) and the same candles;
  there S2 `fastest` packed ticks 4.4 times and zstd `best` 7.9 times, as on USDJPY.
- misa77 and misa77ec (C++ through cgo) read 2.7–4.6 GB/s: 1.2–2.6 times faster than S2
  `fastest` and 2.2–3.9 times faster than zstd `best`. misa77ec `best` packs 2.2–2.5 times
  smaller than S2 `fastest` and 1.3–1.4 times smaller than zstd `best`, but packs only 3–4 MB/s
  in one thread: about 0.6 s for a file of 2 MiB.
- Packing columns are one file at a time. Files are packed in parallel now: on 4 cores 100 MB
  of ticks were written with misa77ec `best` at 8.1 MB/s instead of 2.0, with `fastest` at
  206 MB/s instead of 60.
- With misa77ec `best` filter `2` packs ticks smaller than filter `1` (11.9 times against 11.1);
  on candles filter `1` stays better (12.3 against 10.5).
- Alone, in lzbench, the misa77 codec unpacks these files at 10–18 GB/s.
- The study of about 40 codecs and levels with every filter, and how to run it again:
  [docs/codecs.md](docs/codecs.md).

## Filters
A filter rearranges the records of a file before it is packed and restores them after
unpacking. Fields are 8 bytes wide, so the record size must be a multiple of 8. A difference is
the unsigned 64-bit difference of the bit patterns: it wraps around and restores a `float64`
bit for bit, and close prices differ only in their low bits.

| Id | Name | Packed layout of a file of `time, ask, bid` records |
|---:|---|---|
| `0` | `FilterNone` | records as they are |
| `1` | `FilterColumns` | all time differences, then all ask differences, then all bid ones |
| `2` | `FilterKeyColumn` | all time differences, then `ask, bid` differences record by record |

The fields keep the order of the Go struct. The filter applies to packed files only; raw files
keep their records as they are. Every data file names its filter and data type in its header, so
files of one database may differ, and `Filters()` lists the known ones.

## On disk
```
ticks/
├── series.toml            format version, UUID, data type, sizes, filter, compression
├── series.lock            exclusive lock of the owner
├── series.journal         write-ahead journal (Journal = sync)
├── 00000000000000000001   data file: 56-byte header + records, named by its first key
└── 00000000000000004097
```
The header of a data file: magic of the codec (8 bytes), record count (8), UUID of the database
(16), filter (8), data type (16, zero-padded).
Every data file and the journal carry the UUID of their database. A file of another database is
skipped with a warning (read-only) or reset (writable). A crash may leave a stale record count:
it is repaired when the database is opened for writing.

## Format versions
- `series`: Entry point. `New` reads `version` from `series.toml` and opens the database with the
  engine of that format.
- `series/types`: What every format shares: `Database`, `Batch`, `Config`, `Mode`, `Slice`,
  `Status`, `UUID`, `Logger`.
- `series/latest`: The engine of the current format (`CurrentVersion`). New databases are created
  here.
- `series/v<N>`: A frozen engine of an older format, added when the format changes.
  `series/v5` reads and writes format 5 (32-byte headers, no data type, no filter);
  `OldestVersion` is the oldest format `New` opens.

When the format changes, `latest` is copied to `v<N>` and frozen, and `New` routes version `N`
there; then the format changes in `latest`. A database of a format without an engine is
refused, so it has to be created again.

## Concurrency
- One owner at a time: `New` takes an exclusive lock on `series.lock`; a second `New` on the same
  folder fails, in this process or another one.
- Inside the owner a `Database` is safe for concurrent use: reads run in parallel, writes are
  serialized. A `Batch` is safe for concurrent use as well. Readers unpack and copy files at the
  same time: a file one of them unpacks is waited for by the others, a file being read stays in
  the cache. On 20 cores 78 readers of years of S2 ticks keep 17 cores busy (6 before).
- A background goroutine stores packed files and merges half-empty ones; `Free` stops it.
- A full file at the end is packed in its own goroutine while the next one fills. All databases
  of the process share the packing slots: no more files than cores are packed at once. A write
  into a file that is being packed, its eviction, `Sync` and `Free` wait for it. misa77ec `best`
  needs about 90 MB of memory for each file packed at once.
- Memory: the open databases of a process share one pool. Each keeps up to `CacheFiles` unpacked
  files; together they keep no more than `SetMemoryLimit` allows, 1 GiB by default. Over the
  limit every database keeps its part of it, in proportion to `CacheFiles`, but at least two
  files, and reads ahead less. The limit is soft: a read never waits for memory; the database
  that reads gives back its oldest files at once, the others in the background. Free buffers
  (up to a sixteenth of the limit), 4 buffers of packed files and the packing slots are shared
  too; they go back when the last database closes. `Memory()` tells the limit, the need of the
  open databases, the cached files and the buffers kept. Databases of format 5 keep their own.

## Performance
Records of 24 bytes (`uint64` key and two `float64`), sequential keys, a database of 64 files.
`make bench` runs the benchmarks of `latest`. Results on a cloud VM with 4 vCPU (Intel Xeon,
2.1 GHz), Linux, Go 1.27.4:

| Scenario | Benchmark | Time per call | Records per second | Allocations |
|---|---|---:|---:|---:|
| Write 1 record | `Write_Small` | 131 ns | 7.6 M | 0 |
| Write 64 records | `Write_Medium` | 1.5 µs | 42 M | 0 |
| Write 4096 records | `Write_Large` | 80 µs | 51 M | 0 |
| Write 65536 records | `Write_Huge` | 1.4 ms | 47 M | 6 |
| The same with S2 (ratio 2.5) | `WriteS2_Huge` | 3.5 ms | 19 M | 15 |
| The same with zstd (ratio 3.3) | `WritePacked_Huge` | 6.5 ms | 10 M | 15 |
| Write 1 record through a batch | `Batch_Small` | 76 ns | 13 M | 0 |
| Write 1 record with `Journal = sync` | `WriteJournal_Small` | 157 µs | 6.4 k | 0 |
| Read 1 record | `Read_Small` | 92 ns | 11 M | 0 |
| Read 64 records | `Read_Medium` | 332 ns | 193 M | 0 |
| Read 4096 records | `Read_Large` | 6.0 µs | 680 M | 0 |
| Read 65536 records | `Read_Huge` | 186 µs | 353 M | 0 |
| The same from S2 files (ratio 2.9) | `ReadS2_Huge` | 1.1 ms | 57 M | 10 |
| The same from zstd files (ratio 4.8) | `ReadPacked_Huge` | 2.5 ms | 27 M | 10 |
| The same from S2 files, filter 1 (ratio 6.1) | `ReadFilterS2_Huge` | 0.8 ms | 83 M | 10 |
| The same from zstd files, filter 1 (ratio 9.3) | `ReadFilterPacked_Huge` | 1.9 ms | 34 M | 10 |

What follows from the numbers:
- Raw files read at memory speed; S2 costs about 6 times and zstd about 13 times more on reads,
  in exchange for 2.5–5 times less disk.
- Filter 1 packs the ticks of the benchmark twice as small, and their reads are 1.3–1.4 times
  faster (the read rows were measured in one run). Ticks of a market simulator packed 1.4–1.6
  times smaller, and their reads from the page cache were up to a third slower: the filter is
  one more pass over the records. Measure your own data before choosing a filter.
- Write records in groups or through a batch: one record per call is about 6 times slower per
  record than 64.
- A synchronous journal is bound by `fsync` of the disk, not by the library.

`Benchmark` (and `make profile`) finds the best `FileSize` and `Prefetch` for a given disk.

## Limitations
- Fixed record size per database; keys are unique `uint64` values.
- One process owns a database at a time; there are no shared readers across processes.
- Little-endian data files: a database moved between machines of different byte order is not
  readable.
- Linux is the main platform. Windows and other Unix systems build; their file locking and
  `fsync` paths are in `platform_*.go`.

## Contents
- `series.go`, `types.go` — the facade: `New` and the public names.
- `types/` — interfaces and types shared by every format.
- `latest/` — the engine: `database.go` (open, files, headers), `write.go`, `read.go`,
  `batch.go`, `storage.go` (packing and cache), `prefetch.go`, `compact.go`, `journal.go`,
  `check.go`, `status.go`, `sync.go`, `benchmark.go`, `platform_*.go`.
- `latest/filter.go`, `latest/filter.c` — the filters: C with cgo, Go without it.
- `internal/misa77/` — the cgo binding of misa77; `upstream/` holds its release 0.9.0 as it is.
- `v5/` — the frozen engine of format 5.
- `latest/database_test.go`, `latest/stress_test.go` — tests and benchmarks.
- `docs/codecs.md` — the study of codecs on market data.
- `docs/logo.svg`, `docs/logo.png`, `docs/social-preview.svg`, `docs/social-preview.png` — the
  logo and the GitHub social preview (SVG sources and PNG renderings).

## Building and testing
- `make test` — `go vet` and tests with coverage.
- `make race` — tests with the race detector.
- `make stress` — a long randomized test against a model, on `/dev/shm` by default
  (`STRESS_DURATION=24h`, `STRESS_DIR`).
- `make bench` — the benchmarks of `latest`.
- `make profile` — a CPU and memory profile of one benchmark (`PROFILE_BENCH=Packed_Huge`).
- `make clean` — removes the profiles.

## License
go-series is free software distributed under the [MIT License](LICENSE.md), one of the most
permissive open source licenses. In short:
- **You may** use, copy, modify, merge, publish, distribute, sublicense and sell the software,
  in open source and in closed-source commercial products alike.
- **You must** keep the copyright notice and the license text in all copies or substantial
  portions of the software.
- **No warranty:** the software is provided "as is", and the authors are not liable for any
  claim or damages arising from its use.

This summary is for convenience only; the full text in [LICENSE.md](LICENSE.md) is what applies.
SPDX identifier: `MIT`.

`internal/misa77/upstream` is [misa77](https://github.com/welcome-to-the-sunny-side/misa77)
0.9.0 by Shreyas Ghildiyal, MIT license, its text in
[internal/misa77/upstream/LICENSE](internal/misa77/upstream/LICENSE).
