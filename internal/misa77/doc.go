// Package misa77 binds misa77 0.9.0, a C++ codec of Shreyas Ghildiyal (MIT license) built for the
// fastest decompression, to Go through cgo. The sources in the folder upstream are the release
// v0.9.0 as it is, without its experimental part; they are never edited, because the format of
// misa77 changes between its versions. Levels 1 to 6 are pure LZ, levels 11 to 13 add Huffman
// codes (misa77ec in lzbench). One Decompress reads every level. Without cgo every function
// fails.
package misa77
