package alosmap

import (
	"math/bits"
	"unsafe"

	"github.com/zeebo/xxh3"
)

const (
	hashSeed0 = 0xa0761d6478bd642f
	hashSeed1 = 0xe7037ed1a0b428db
	hashSeed2 = 0x8ebc6af09c88c6e3
	hashSeed3 = 0x589965cc75374cc3

	hashTinyStringMin  = 1
	hashShortStringMin = 4
	hashMidStringMin   = 9
	hashMidStringMax   = 16
)

func hashString(seed uint64, input string) uint64 {
	length := len(input)
	if length == 0 {
		return seed ^ hashSeed0
	}

	if length > 16 {
		return xxh3.HashStringSeed(input, seed)
	}

	base := unsafe.Pointer(unsafe.StringData(input))

	if length < hashShortStringMin {
		return hashTinyString(seed, base, length)
	}
	if length < hashMidStringMin {
		return hashShortString(seed, base, length)
	}
	return hashMidString(seed, base, length)
}

func hashTinyString(seed uint64, base unsafe.Pointer, length int) uint64 {
	lo := uint32(*(*byte)(base))
	lo |= uint32(*(*byte)(unsafe.Add(base, length>>1))) << 8
	lo |= uint32(*(*byte)(unsafe.Add(base, length-1))) << 16
	return mix(seed^(uint64(length)*hashSeed0)^uint64(lo)^hashSeed1, hashSeed2)
}

func hashShortString(seed uint64, base unsafe.Pointer, length int) uint64 {
	packed := uint64(readUint32(base, 0))<<32 | uint64(readUint32(base, length-4))
	return mixWord(seed ^ uint64(length)*hashSeed0 ^ packed)
}

func hashMidString(seed uint64, base unsafe.Pointer, length int) uint64 {
	return mix(hashSeed1^uint64(length), mix(seed^(uint64(length)*hashSeed0)^readUint64(base, 0)^hashSeed1, readUint64(base, length-8)^hashSeed2))
}

func readUint32(base unsafe.Pointer, offset int) uint32 {
	return *(*uint32)(unsafe.Add(base, offset))
}

func mix(left uint64, right uint64) uint64 {
	high, low := bits.Mul64(left, right)
	return high ^ low
}

func mixWord(word uint64) uint64 {
	return mix(word^hashSeed0, word^hashSeed1)
}

func avalanche(value uint64) uint64 {
	value ^= value >> 32
	value *= hashSeed0
	value ^= value >> 29
	value *= hashSeed1
	value ^= value >> 32
	return value
}

func readUint64(base unsafe.Pointer, offset int) uint64 {
	return *(*uint64)(unsafe.Add(base, offset))
}

func hashInt64(seed uint64, key int64) uint64 {
	return mixWord(seed ^ uint64(key))
}

func hashKey(seed uint64, k Key) uint64 {
	if k.isInt {
		return hashInt64(seed, k.i)
	}
	return hashString(seed, k.s)
}
