package types

type Batch interface {
	Flush() error
	Free()
}

type Database interface {
	Check() error
	Compact() error
	Config() Config
	Free()
	NewBatch() (Batch, FreeFunc, error)
	Read(key uint64, target Slice) (int, error)
	ReadBatch(batch Batch, key uint64, target Slice) (int, error)
	Status() (Status, error)
	Sync() error
	Write(source Slice) error
	WriteBatch(batch Batch, source Slice) error
}
