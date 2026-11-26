package alosmap

import _ "unsafe"

//go:linkname exactMonotonicNow runtime.nanotime
func exactMonotonicNow() int64
