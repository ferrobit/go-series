// Package v5 is the frozen engine of format 5 of the series database. Package
// github.com/ferrobit/go-series opens a database whose series.toml names version 5 with it, so
// older databases stay readable and writable without conversion. New databases get the current
// format of package latest.
//
// The API matches package latest without data types, filters and the function Levels: a data
// file has a 32-byte header and is packed without a filter. Applications should not import this
// package directly.
package v5
