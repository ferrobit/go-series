package types

import (
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"
)

type testTick struct {
	Time  uint64
	Price [2]float64
}

type testRate struct {
	Time   int64
	Prices [4]float64
	Volume [3]int64
}

func TestMakeRawSlice_Sizes(t *testing.T) {
	t.Parallel()
	size := int(unsafe.Sizeof(testTick{}))
	{
		slice := MakeRawSlice(make([]byte, 3*size+1), size)
		require.NoError(t, slice.Err())
		require.Equal(t, size, slice.Size())
		require.Equal(t, 3, slice.Count())
		require.Len(t, slice.Data(), 3*size)
	}
	{
		slice := MakeRawSlice(nil, size)
		require.NoError(t, slice.Err())
		require.Zero(t, slice.Count())
		require.Empty(t, slice.Data())
	}
	{
		slice := MakeRawSlice(make([]byte, 8), 0)
		require.Error(t, slice.Err())
		require.Zero(t, slice.Count())
	}
}

func TestMakeSlice_Types(t *testing.T) {
	t.Parallel()
	size := int(unsafe.Sizeof(testTick{}))
	{
		slice := MakeSlice(make([]testTick, 2))
		require.NoError(t, slice.Err())
		require.Equal(t, size, slice.Size())
		require.Equal(t, 2, slice.Count())
		require.Len(t, slice.Data(), 2*size)
	}
	{
		slice := MakeSlice(make([]testRate, 3))
		require.NoError(t, slice.Err())
		require.Equal(t, int(unsafe.Sizeof(testRate{})), slice.Size())
		require.Len(t, slice.Data(), 3*slice.Size())
	}
	{
		slice := MakeSlice[testTick](nil)
		require.NoError(t, slice.Err())
		require.Zero(t, slice.Count())
		require.Empty(t, slice.Data())
	}
	{
		slice := MakeSlice(make([]struct{}, 3))
		require.Error(t, slice.Err())
		require.Equal(t, 3, slice.Count())
	}
}
