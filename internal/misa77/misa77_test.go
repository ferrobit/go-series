//go:build cgo

package misa77

import (
	"encoding/binary"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"
)

func makeTicks(count int) []byte {
	result, random := make([]byte, 0, count*24), rand.New(rand.NewPCG(1, 2))
	time, price := uint64(1_700_000_000_000), 1.08
	for range count {
		time += uint64(random.IntN(900) + 1)
		price += float64(random.IntN(21)-10) * 0.00001
		result = binary.LittleEndian.AppendUint64(result, time)
		result = binary.LittleEndian.AppendUint64(result, uint64(price*1e5))
		result = binary.LittleEndian.AppendUint64(result, uint64(price*1e5)+uint64(random.IntN(3)))
	}
	return result
}

func compressLevel(t *testing.T, source []byte, level int) []byte {
	bound, err := Bound(len(source), level)
	require.NoError(t, err)
	result, err := Compress(make([]byte, bound), source, level)
	require.NoError(t, err)
	return result
}

func TestBound_Levels(t *testing.T) {
	t.Parallel()
	for level := range 15 {
		bound, err := Bound(1024, level)
		if ValidLevel(level) {
			require.NoError(t, err)
			require.GreaterOrEqual(t, bound, 1024)
		} else {
			require.ErrorContains(t, err, "unsupported misa77 level")
		}
	}
	_, err := Bound(-1, LevelFirst)
	require.ErrorContains(t, err, "invalid size")
}

func TestCompress_RoundTrip(t *testing.T) {
	t.Parallel()
	source := makeTicks(20_000)
	for _, level := range []int{1, 2, 3, 4, 5, 6, 11, 12, 13} {
		packed := compressLevel(t, source, level)
		require.Less(t, len(packed), len(source)/2)
		size, err := DecompressedSize(packed)
		require.NoError(t, err)
		require.Equal(t, len(source), size)
		target, err := Decompress(make([]byte, size), packed)
		require.NoError(t, err)
		require.Equal(t, source, target)
	}
}

func TestCompress_Empty(t *testing.T) {
	t.Parallel()
	for _, level := range []int{LevelFirst, LevelLast, EntropyLevelLast} {
		packed := compressLevel(t, nil, level)
		target, err := Decompress(nil, packed)
		require.NoError(t, err)
		require.Empty(t, target)
	}
}

func TestCompress_ShortTarget(t *testing.T) {
	t.Parallel()
	source := makeTicks(100)
	{
		_, err := Compress(make([]byte, 10), source, LevelLast)
		require.ErrorContains(t, err, "shorter than bound")
	}
	{
		_, err := Compress(make([]byte, 1<<20), source, 7)
		require.ErrorContains(t, err, "unsupported misa77 level")
	}
}

func TestDecompress_Corrupt(t *testing.T) {
	t.Parallel()
	source := makeTicks(5_000)
	for _, level := range []int{3, LevelLast, EntropyLevelLast} {
		packed := compressLevel(t, source, level)
		{
			_, err := Decompress(make([]byte, len(source)-1), packed)
			require.ErrorContains(t, err, "exceeds target")
		}
		{
			_, err := Decompress(make([]byte, len(source)), packed[:len(packed)/2])
			require.ErrorContains(t, err, "corrupt compressed data")
		}
		{
			broken := append([]byte(nil), packed...)
			for index := 16; index < len(broken); index += 7 {
				broken[index] ^= 0x5a
			}
			target, err := Decompress(make([]byte, len(source)), broken)
			if err == nil {
				require.NotEqual(t, source, target)
			} else {
				require.ErrorContains(t, err, "corrupt compressed data")
			}
		}
	}
	{
		_, err := Decompress(make([]byte, 10), []byte{1, 2, 3})
		require.ErrorContains(t, err, "too short")
	}
	{
		_, err := DecompressedSize(nil)
		require.ErrorContains(t, err, "too short")
	}
}

func BenchmarkDecompress_Level6(b *testing.B) {
	benchmarkDecompress(b, LevelLast)
}

func BenchmarkDecompress_Level13(b *testing.B) {
	benchmarkDecompress(b, EntropyLevelLast)
}

func benchmarkDecompress(b *testing.B, level int) {
	source := makeTicks(87_381)
	bound, _ := Bound(len(source), level)
	packed, _ := Compress(make([]byte, bound), source, level)
	target := make([]byte, len(source))
	b.SetBytes(int64(len(source)))
	for b.Loop() {
		if _, err := Decompress(target, packed); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(len(source))/float64(len(packed)), "ratio")
}
