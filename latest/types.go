package latest

import (
	"github.com/ferrobit/go-series/types"
)

// Batch buffers many small writes; see types.Batch.
type Batch = types.Batch

// Config describes a database; see types.Config for every field.
type Config = types.Config

// Database is an open database; see types.Database for its methods.
type Database = types.Database

// FreeFunc closes what a constructor returned; it is never nil.
type FreeFunc = types.FreeFunc

// Logger receives warnings and background errors; see types.Logger.
type Logger = types.Logger

// Mode tells New how to open a database.
type Mode = types.Mode

// NilLogger is a Logger that discards every message.
type NilLogger = types.NilLogger

// Slice is a view of records as bytes; see MakeSlice and MakeRawSlice.
type Slice = types.Slice

// Status describes the files of a database; see types.Status.
type Status = types.Status

// UUID identifies a database.
type UUID = types.UUID

const (
	// ConfigName is the name of the configuration file in the folder of a database.
	ConfigName = types.ConfigName
	// ModeAccess masks the access part of a Mode.
	ModeAccess = types.ModeAccess
	// ModeCreate creates the database if the folder holds none.
	ModeCreate = types.ModeCreate
	// ModeExclusive, with ModeCreate, fails if the database exists.
	ModeExclusive = types.ModeExclusive
	// ModeReadOnly opens a database for reading; a write fails.
	ModeReadOnly = types.ModeReadOnly
	// ModeReadWrite opens a database for reading and writing.
	ModeReadWrite = types.ModeReadWrite
	// ModeTruncate removes all records on open.
	ModeTruncate = types.ModeTruncate
	// ModeWriteOnly opens a database for writing; a read fails.
	ModeWriteOnly = types.ModeWriteOnly
	// UUIDLength is the length of the text form of a UUID.
	UUIDLength = types.UUIDLength
	// UUIDSize is the size of a UUID in bytes.
	UUIDSize = types.UUIDSize
)

// MakeSlice views items as bytes without copying; T is the fixed-size record type.
func MakeSlice[T any](items []T) Slice {
	return types.MakeSlice(items)
}

// MakeRawSlice views data as records of size bytes.
func MakeRawSlice(data []byte, size int) Slice {
	return types.MakeRawSlice(data, size)
}

// NewUUID returns a new random UUID.
func NewUUID() (UUID, error) {
	return types.NewUUID()
}

// NilFreeFunc is the empty FreeFunc returned with an error.
func NilFreeFunc() {
}

// ParseUUID parses the text form of a UUID; a zero UUID is refused.
func ParseUUID(text string) (UUID, error) {
	return types.ParseUUID(text)
}
