package latest

import (
	"github.com/ferrobit/go-series/types"
)

type Batch = types.Batch
type Config = types.Config
type Database = types.Database
type FreeFunc = types.FreeFunc
type Logger = types.Logger
type Mode = types.Mode
type NilLogger = types.NilLogger
type Slice = types.Slice
type Status = types.Status
type UUID = types.UUID

const (
	ConfigName    = types.ConfigName
	ModeAccess    = types.ModeAccess
	ModeCreate    = types.ModeCreate
	ModeExclusive = types.ModeExclusive
	ModeReadOnly  = types.ModeReadOnly
	ModeReadWrite = types.ModeReadWrite
	ModeTruncate  = types.ModeTruncate
	ModeWriteOnly = types.ModeWriteOnly
	UUIDLength    = types.UUIDLength
	UUIDSize      = types.UUIDSize
)

func MakeSlice[T any](items []T) Slice {
	return types.MakeSlice(items)
}

func MakeRawSlice(data []byte, size int) Slice {
	return types.MakeRawSlice(data, size)
}

func NewUUID() (UUID, error) {
	return types.NewUUID()
}

func NilFreeFunc() {
}

func ParseUUID(text string) (UUID, error) {
	return types.ParseUUID(text)
}
