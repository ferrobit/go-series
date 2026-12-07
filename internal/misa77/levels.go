package misa77

import (
	"fmt"
	"math"
)

const (
	// LevelFirst is the fastest pure LZ level.
	LevelFirst = 1
	// LevelLast is the smallest pure LZ level, the only one of the heavy format.
	LevelLast = 6
	// EntropyLevelFirst is the fastest level with Huffman codes.
	EntropyLevelFirst = 11
	// EntropyLevelLast is the smallest level with Huffman codes.
	EntropyLevelLast = 13
	// Version is the release of misa77 in the folder upstream.
	Version = "0.9.0"
	maxSize = min(math.MaxInt, 1_000_000_000_000_000)
)

// ValidLevel reports whether level is a level of misa77: 1 to 6 or 11 to 13.
func ValidLevel(level int) bool {
	return (level >= LevelFirst && level <= LevelLast) ||
		(level >= EntropyLevelFirst && level <= EntropyLevelLast)
}

func checkLevel(level int) error {
	if !ValidLevel(level) {
		return fmt.Errorf("unsupported misa77 level (%v)", level)
	}
	return nil
}
