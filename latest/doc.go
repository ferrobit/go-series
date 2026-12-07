// Package latest is the engine of the current format of the series database, [CurrentVersion].
// Package github.com/ferrobit/go-series creates every new database with it and opens with it
// every database whose series.toml names this format; older formats have frozen packages of
// their own, such as v5.
//
// Applications use package github.com/ferrobit/go-series, which re-exports this API; the
// package overview there describes records, keys, compression, filters and concurrency.
package latest
