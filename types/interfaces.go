package types

// Batch buffers many small writes and writes them in groups: when the buffer is full
// ([Config.BatchSize], [Config.BatchCount]), after [Config.BatchTimeout], on Flush and on
// Free. Make one with [Database.NewBatch] and write through [Database.WriteBatch]. A Batch is
// safe for concurrent use.
type Batch interface {
	// Flush writes the buffered records now and returns the error of this or of an earlier
	// background write.
	Flush() error
	// Free writes the buffered records and releases the batch. It cannot return an error, it
	// logs it; call Flush before Free to check for errors.
	Free()
}

// Database is an open database of fixed-size records ordered by a 64-bit key, as New of
// package series returns it. Its methods are safe for concurrent use: reads run in parallel,
// writes are serialized.
type Database interface {
	// Check verifies the headers, the record counts and the key order of every data file.
	Check() error
	// Compact merges runs of half-empty data files now. A writable database also does it in
	// the background.
	Compact() error
	// Config returns the effective configuration: the stored values with the runtime ones of
	// the caller.
	Config() Config
	// Free writes what is buffered, stops the background work and releases the lock of the
	// database. The FreeFunc returned by New calls it. Free cannot return an error, it logs
	// it; call Sync before Free to check for errors.
	Free()
	// NewBatch makes a [Batch] for many small writes; call the returned [FreeFunc] when done.
	NewBatch() (Batch, FreeFunc, error)
	// Read fills target with the records whose keys are greater than or equal to key, in key
	// order, and returns their count. To read the next page, call Read again with the last
	// key plus one. It does not allocate on raw files.
	Read(key uint64, target Slice) (int, error)
	// ReadBatch writes the buffered records of batch, then reads like Read, so that the
	// records written through the batch are seen.
	ReadBatch(batch Batch, key uint64, target Slice) (int, error)
	// Status counts the files, records and sizes of the database. It reads only the folder and
	// the file headers and takes no lock of the database, so it does not wait for writers; files
	// that change meanwhile make the result approximate.
	Status() (Status, error)
	// Sync flushes the data files to disk or, with a journal, checkpoints the journal.
	Sync() error
	// Write stores the records of source. Their keys must grow strictly; keys 0 and
	// ^uint64(0) are reserved. A record with a stored key replaces it, and records may go
	// before, between or after the stored ones. It does not allocate on raw files.
	Write(source Slice) error
	// WriteBatch adds the records of source to batch; they are written in a group later.
	WriteBatch(batch Batch, source Slice) error
}
