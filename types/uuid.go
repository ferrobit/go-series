package types

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
)

type UUID [UUIDSize]byte

const (
	UUIDLength = 36
	UUIDSize   = 16
)

func NewUUID() (UUID, error) {
	var result UUID
	if _, err := rand.Read(result[:]); err != nil {
		return UUID{}, fmt.Errorf("failed to read random bytes: %w", err)
	}
	// NOTE: Version 4 (random) and the RFC 9562 variant.
	result[6], result[8] = result[6]&0x0f|0x40, result[8]&0x3f|0x80
	return result, nil
}

func ParseUUID(text string) (UUID, error) {
	var result UUID
	if len(text) != UUIDLength || text[8] != '-' || text[13] != '-' || text[18] != '-' ||
		text[23] != '-' {
		return UUID{}, fmt.Errorf("invalid UUID '%v'", text)
	}
	digits := text[:8] + text[9:13] + text[14:18] + text[19:23] + text[24:]
	if _, err := hex.Decode(result[:], []byte(digits)); err != nil {
		return UUID{}, fmt.Errorf("invalid UUID '%v': %w", text, err)
	} else if result == (UUID{}) {
		return UUID{}, errors.New("UUID is zero")
	}
	return result, nil
}

func (self UUID) String() string {
	var buffer [UUIDLength]byte
	hex.Encode(buffer[:8], self[:4])
	hex.Encode(buffer[9:13], self[4:6])
	hex.Encode(buffer[14:18], self[6:8])
	hex.Encode(buffer[19:23], self[8:10])
	hex.Encode(buffer[24:], self[10:])
	buffer[8], buffer[13], buffer[18], buffer[23] = '-', '-', '-', '-'
	return string(buffer[:])
}
