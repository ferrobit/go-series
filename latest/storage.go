package latest

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"time"

	"github.com/ferrobit/go-series/internal/misa77"
	"github.com/klauspost/compress/s2"
	"github.com/klauspost/compress/zstd"
)

type packer struct {
	encoder  *zstd.Encoder
	decoder  *zstd.Decoder
	buffers  [][]byte
	packed   []byte
	filtered []byte
	prefetch [][]byte
	loaded   int
	clock    uint64
}

const (
	// CompressionDefault is the default codec: CompressionMisa77EC at LevelBest when misa77 is
	// built in (cgo), CompressionS2 at LevelFastest without cgo.
	CompressionDefault = "default"
	// CompressionMisa77 packs full data files with misa77 levels 1 to 6 (pure LZ): slow packing,
	// the fastest unpacking, about twice the speed of S2 and LZ4. Needs cgo.
	CompressionMisa77 = "misa77"
	// CompressionMisa77EC packs full data files with misa77 levels 11 to 13 (LZ and Huffman
	// codes): slow packing, files about as small as zstd's best levels give, unpacking several
	// times faster than zstd. Needs cgo.
	CompressionMisa77EC = "misa77ec"
	// CompressionNone keeps data files unpacked.
	CompressionNone = "none"
	// CompressionS2 packs full data files with S2: fast packing, the fastest unpacking.
	CompressionS2 = "s2"
	// CompressionZstd packs full data files with zstd: smaller files, slower unpacking.
	CompressionZstd = "zstd"
	// DefaultCacheFiles is the default number of unpacked files kept in memory.
	DefaultCacheFiles = 16
	// DefaultCompressionDelay is the default wait before a full file is packed.
	DefaultCompressionDelay = 5 * time.Second
	// LevelBest packs smallest and slowest; unpacking stays as fast. An empty
	// Config.CompressionLevel means it for misa77 and misa77ec.
	LevelBest = "best"
	// LevelBetter packs smaller than LevelFastest and a little slower.
	LevelBetter = "better"
	// LevelDefault is the middle level of zstd (about zstd level 3) and of misa77 (level 3); S2
	// takes it as LevelFastest.
	LevelDefault = "default"
	// LevelFastest packs fastest; an empty Config.CompressionLevel means it for S2 and zstd.
	LevelFastest = "fastest"
	// Misa77Magic starts the header of a data file packed with misa77 or misa77ec.
	Misa77Magic = uint64(0x6173696d78626f6d) // NOTE: Bytes "mobxmisa" on little-endian.
	// PackedMagic starts the header of a data file packed with zstd.
	PackedMagic = uint64(0x6474737a78626f6d) // NOTE: Bytes "mobxzstd" on little-endian.
	// S2Magic starts the header of a data file packed with S2.
	S2Magic = uint64(0x3273327378626f6d) // NOTE: Bytes "mobxs2s2" on little-endian.
)

// Compressions returns the codecs this format knows: CompressionNone, CompressionS2,
// CompressionZstd, CompressionMisa77 and CompressionMisa77EC. The last two need cgo.
func Compressions() []string {
	return []string{CompressionNone, CompressionS2, CompressionZstd, CompressionMisa77,
		CompressionMisa77EC}
}

// DefaultCompression returns the codec CompressionDefault stands for: CompressionMisa77EC when
// misa77 is built in (cgo), CompressionS2 otherwise.
func DefaultCompression() string {
	if misa77.Available {
		return CompressionMisa77EC
	}
	return CompressionS2
}

// DefaultLevel returns the level an empty Config.CompressionLevel means for a codec: LevelBest
// for misa77 and misa77ec, LevelFastest for the others.
func DefaultLevel(compression string) string {
	if compression == CompressionDefault {
		compression = DefaultCompression()
	}
	if compression == CompressionMisa77 || compression == CompressionMisa77EC {
		return LevelBest
	}
	return LevelFastest
}

// Levels returns the levels of a codec from the fastest to the smallest: fastest, better and best
// for S2 (Encode, EncodeBetter, EncodeBest of klauspost/compress); fastest, default, better and
// best for zstd (about zstd levels 1, 3, 7 and 11) and misa77 (levels 1, 3, 5 and 6); fastest,
// better and best for misa77ec (levels 11, 12 and 13). CompressionDefault has the levels of
// DefaultCompression. No compression and an unknown codec have none. Unpacking speed hardly
// depends on the level, packing does.
func Levels(compression string) []string {
	if compression == CompressionDefault {
		compression = DefaultCompression()
	}
	switch compression {
	case CompressionS2, CompressionMisa77EC:
		return []string{LevelFastest, LevelBetter, LevelBest}
	case CompressionZstd, CompressionMisa77:
		return []string{LevelFastest, LevelDefault, LevelBetter, LevelBest}
	}
	return nil
}

func checkLevel(compression, level string) error {
	levels := Levels(compression)
	if compression == CompressionNone {
		levels = Levels(CompressionZstd)
	}
	if !slices.Contains(levels, level) {
		return fmt.Errorf("unsupported compression level '%v' of '%v'", level, compression)
	}
	return nil
}

func encoderLevel(level string) (zstd.EncoderLevel, error) {
	switch level {
	case "", LevelFastest:
		return zstd.SpeedFastest, nil
	case LevelDefault:
		return zstd.SpeedDefault, nil
	case LevelBetter:
		return zstd.SpeedBetterCompression, nil
	case LevelBest:
		return zstd.SpeedBestCompression, nil
	}
	return 0, fmt.Errorf("unsupported compression level '%v'", level)
}

func misa77Level(compression, level string) int {
	if compression == CompressionMisa77EC {
		switch level {
		case LevelFastest:
			return misa77.EntropyLevelFirst
		case LevelBetter:
			return misa77.EntropyLevelFirst + 1
		}
		return misa77.EntropyLevelLast
	}
	switch level {
	case LevelFastest:
		return misa77.LevelFirst
	case LevelDefault:
		return 3
	case LevelBetter:
		return 5
	}
	return misa77.LevelLast
}

func packedMagic(magic uint64) bool {
	return magic == PackedMagic || magic == S2Magic || magic == Misa77Magic
}

func packedSize(size int) int {
	if bound, err := misa77.Bound(size, misa77.EntropyLevelLast); err == nil {
		return max(bound, s2.MaxEncodedLen(size))
	}
	return s2.MaxEncodedLen(size)
}

func alignSize(size int) int {
	return (size + FieldSize - 1) &^ (FieldSize - 1)
}

func growBuffer(buffer []byte, size, capacity int) []byte {
	if cap(buffer) < size {
		// NOTE: Rare: the buffer grows once to its capacity and is reused, its content is kept.
		return append(make([]byte, 0, max(size, capacity)), buffer...)[:size]
	}
	return buffer[:size]
}

func resizeBuffer(buffer []byte, size int) []byte {
	if cap(buffer) < size {
		return make([]byte, size)
	}
	return buffer[:size]
}

func (self *database) compressing() bool {
	return self.config.Compression != CompressionNone
}

func (self *database) codecMagic() uint64 {
	switch self.config.Compression {
	case CompressionS2:
		return S2Magic
	case CompressionMisa77, CompressionMisa77EC:
		return Misa77Magic
	}
	return PackedMagic
}

func (self *database) decodeRecords(magic uint64, source, target []byte) ([]byte, error) {
	switch magic {
	case PackedMagic:
		return self.getPacker().decoder.DecodeAll(source, target[:0])
	case Misa77Magic:
		return misa77.Decompress(target, source)
	}
	if length, err := s2.DecodedLen(source); err != nil {
		return nil, fmt.Errorf("failed to get decoded length: %w", err)
	} else if length > len(target) {
		return nil, fmt.Errorf("decoded length (%v) exceeds buffer", length)
	} else {
		return s2.Decode(target[:length], source)
	}
}

func (self *database) encodeRecords(magic uint64, header, records []byte) ([]byte, error) {
	packer := self.getPacker()
	if magic == PackedMagic {
		return packer.encoder.EncodeAll(records, header), nil
	}
	level, bound := 0, s2.MaxEncodedLen(len(records))
	if magic == Misa77Magic {
		level = misa77Level(self.config.Compression, self.config.CompressionLevel)
		if size, err := misa77.Bound(len(records), level); err != nil {
			return nil, fmt.Errorf("failed to get misa77 bound: %w", err)
		} else {
			bound = size
		}
	}
	size := len(header) + bound
	if cap(header) < size {
		header = append(make([]byte, 0, size), header...)
	}
	target := header[len(header):size]
	switch {
	case magic == Misa77Magic:
		if packed, err := misa77.Compress(target, records, level); err != nil {
			return nil, fmt.Errorf("failed to compress records with misa77: %w", err)
		} else {
			target = packed
		}
	case self.config.CompressionLevel == LevelBest:
		target = s2.EncodeBest(target, records)
	case self.config.CompressionLevel == LevelBetter:
		target = s2.EncodeBetter(target, records)
	default:
		target = s2.Encode(target, records)
	}
	return header[:len(header)+len(target)], nil
}

func (self *database) evictFile(file *dataFile) error {
	if err := self.storeFile(file, self.dataPath(file.name)); err != nil {
		return fmt.Errorf("failed to store data file: %w", err)
	}
	self.releaseFile(file)
	return nil
}

func (self *database) flushFiles() error {
	var result error
	for index := range self.files {
		if file := &self.files[index]; file.packed && file.dirty && file.data != nil {
			result = errors.Join(result, self.storeFile(file, self.dataPath(file.name)))
		}
	}
	return result
}

func (self *database) getBuffer() []byte {
	result := self.takeBuffer()
	clear(result)
	return result
}

func (self *database) getPacker() *packer {
	if self.packer == nil {
		level, _ := encoderLevel(self.config.CompressionLevel)
		encoder, _ := zstd.NewWriter(nil, zstd.WithEncoderLevel(level),
			zstd.WithEncoderConcurrency(1), zstd.WithZeroFrames(true))
		decoder, _ := zstd.NewReader(nil, zstd.WithDecoderConcurrency(2))
		self.packer = &packer{encoder: encoder, decoder: decoder}
	}
	return self.packer
}

func (self *database) loadFile(file *dataFile) error {
	if !file.packed {
		return nil
	}
	packer := self.getPacker()
	packer.clock++
	file.used = packer.clock
	if self.waitLoading(file); file.data != nil {
		return nil
	}
	data := self.takeBuffer()
	if err := self.unpackRecords(file, &packer.packed, data); err != nil {
		self.putBuffer(data)
		return err
	}
	file.data = data
	return nil
}

func (self *database) unpackRecords(file *dataFile, packed *[]byte, data []byte) error {
	path := self.dataPath(file.name)
	handle, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("failed to open packed data file '%v': %w", path, err)
	}
	defer handle.Close()
	info, err := handle.Stat()
	if err != nil {
		return fmt.Errorf("failed to stat packed data file '%v': %w", path, err)
	} else if info.Size() < int64(HeaderSize) {
		return fmt.Errorf("packed data file '%v' is too short (%v)", path, info.Size())
	}
	*packed = resizeBuffer(*packed, int(info.Size()))
	source, size := *packed, file.count*self.config.RecordSize
	target, filter, magic := data[HeaderSize:], FilterNone, uint64(0)
	if _, err = io.ReadFull(handle, source); err != nil {
		return fmt.Errorf("failed to read packed data file '%v': %w", path, err)
	} else if magic = binary.NativeEndian.Uint64(source); !packedMagic(magic) {
		return fmt.Errorf("invalid header magic (%#x) of packed data file '%v'", magic, path)
	} else if count := binary.NativeEndian.Uint64(source[CountOffset:]); count !=
		uint64(file.count) {
		return fmt.Errorf("packed data file '%v' has changed (%v records)", path, count)
	} else if !bytes.Equal(source[UUIDOffset:FilterOffset], self.uuid[:]) {
		return fmt.Errorf("packed data file '%v' has changed (UUID '%v')", path,
			UUID(source[UUIDOffset:FilterOffset]))
	} else if kind := source[TypeOffset:HeaderSize]; !bytes.Equal(kind, self.dataType[:]) {
		return fmt.Errorf("packed data file '%v' has data type '%v', expected '%v'", path,
			typeName(kind), self.config.Type)
	} else if filter = int(binary.NativeEndian.Uint64(source[FilterOffset:])); checkFilter(
		filter, self.config.RecordSize) != nil {
		return fmt.Errorf("packed data file '%v' has unsupported filter (%v)", path, filter)
	} else if filter != FilterNone {
		// NOTE: Filtered records are decompressed behind the packed ones, at an 8-byte boundary;
		// room for the largest packed file keeps the buffer from growing again.
		start, fileSize := alignSize(len(source)), self.config.FileSize
		*packed = growBuffer(*packed, start+size,
			alignSize(HeaderSize+packedSize(fileSize))+fileSize)
		source, target = (*packed)[:len(source)], (*packed)[start:start+size]
	}
	if records, err := self.decodeRecords(magic, source[HeaderSize:], target); err != nil {
		return fmt.Errorf("failed to decompress data file '%v': %w", path, err)
	} else if len(records) != size {
		return fmt.Errorf("unexpected decompressed size (%v) of data file '%v'", len(records),
			path)
	} else if filter != FilterNone {
		decodeFilter(filter, self.config.RecordSize/FieldSize, records,
			data[HeaderSize:HeaderSize+size])
	} else {
		copy(data[HeaderSize:], records)
	}
	clear(data[:HeaderSize])
	clear(data[HeaderSize+size:])
	return nil
}

func (self *database) putBuffer(buffer []byte) {
	packer := self.getPacker()
	packer.buffers = append(packer.buffers, buffer)
	packer.loaded--
}

func (self *database) releaseFile(file *dataFile) {
	if !file.packed {
		file.freeFunc()
		file.freeFunc = NilFreeFunc
	} else if file.data != nil {
		self.putBuffer(file.data)
		file.data = nil
	}
}

func (self *database) storeFile(file *dataFile, path string) error {
	if !file.packed || !file.dirty || file.data == nil {
		return nil
	}
	packer, records, magic := self.getPacker(), self.records(file), file.magic
	if self.compressing() {
		magic = self.codecMagic()
	}
	if filter := self.config.Filter; filter != FilterNone {
		packer.filtered = resizeBuffer(packer.filtered, self.config.FileSize)
		target := packer.filtered[:len(records)]
		encodeFilter(filter, self.config.RecordSize/FieldSize, records, target)
		records = target
	}
	header := packer.packed[:0]
	header = binary.NativeEndian.AppendUint64(header, magic)
	header = binary.NativeEndian.AppendUint64(header, uint64(file.count))
	header = append(header, self.uuid[:]...)
	header = binary.NativeEndian.AppendUint64(header, uint64(self.config.Filter))
	header = append(header, self.dataType[:]...)
	if packed, err := self.encodeRecords(magic, header, records); err != nil {
		return fmt.Errorf("failed to pack data file '%v': %w", path, err)
	} else {
		packer.packed = packed
	}
	if err := writeFile(path, self.journal != nil, packer.packed); err != nil {
		return fmt.Errorf("failed to write packed data file '%v': %w", path, err)
	}
	file.magic, file.dirty = magic, false
	return nil
}

func (self *database) takeBuffer() []byte {
	packer := self.getPacker()
	packer.loaded++
	if length := len(packer.buffers); length != 0 {
		result := packer.buffers[length-1]
		packer.buffers = packer.buffers[:length-1]
		return result
	}
	return make([]byte, HeaderSize+self.config.FileSize)
}

func (self *database) trimCache() error {
	if self.packer == nil {
		return nil
	}
	var result error
	for self.packer.loaded > max(self.config.CacheFiles, 1) {
		victim := -1
		for index := range self.files {
			if file := &self.files[index]; file.packed && file.data != nil &&
				(victim < 0 || file.used < self.files[victim].used) {
				victim = index
			}
		}
		if victim < 0 {
			break
		} else if err := self.evictFile(&self.files[victim]); err != nil {
			result = errors.Join(result, err)
			break
		}
	}
	return result
}
