# go-series — append-only time series storage for Go

[![Go Reference](https://pkg.go.dev/badge/github.com/ferrobit/go-series.svg)](https://pkg.go.dev/github.com/ferrobit/go-series)

## Installation
```sh
go get github.com/ferrobit/go-series
```
The import path is `github.com/ferrobit/go-series`, the package name is `series`.

## Overview
A database is a folder with `series.toml`, a lock file, an optional journal and data files of
fixed-size records. The first 8 bytes of a record are its key (native `uint64`), records are kept
sorted by key. Data files are memory-mapped; full files can be packed with S2 or zstd.
Reads and writes do not allocate.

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

## Layout
| Package | Purpose |
|---|---|
| `series` | Entry point. `New` reads `version` from `series.toml` and opens the database with the engine of that format. |
| `series/types` | Interfaces and types shared by every format: `Database`, `Batch`, `Config`, `Mode`, `Slice`, `Status`, `UUID`, `Logger`. |
| `series/latest` | Engine of the current format (`CurrentVersion`). |
| `series/v<N>` | Frozen engine of an older format, added when the format changes. |

A database of a format without an engine is refused; it has to be created again.

## Development
```sh
make test     # vet and tests with coverage
make race     # tests with the race detector
make stress   # long stress test on /dev/shm (STRESS_DURATION=24h)
make profile  # CPU profile of a benchmark (PROFILE_BENCH=Packed_Huge)
```

## License
MIT, see [LICENSE.md](LICENSE.md).
