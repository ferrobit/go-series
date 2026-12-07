// Package types holds what every format of the series database shares: the [Database] and
// [Batch] interfaces, [Config], [Mode], [Slice], [Status], [UUID] and [Logger].
//
// Applications open databases with package github.com/ferrobit/go-series, which re-exports
// these names; this package is imported directly only by the engines of the formats.
package types
