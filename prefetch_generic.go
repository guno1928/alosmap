//go:build !amd64

package alosmap

import "unsafe"

// prefetchT0 falls back to a no-op on non-amd64 architectures.
func prefetchT0(addr unsafe.Pointer) {}

func prefetchGroupSlots(group unsafe.Pointer) {}

func prefetchSpan(addr unsafe.Pointer, size uintptr) {}

func prefetchSlotEntries(block unsafe.Pointer, lastByte uintptr) {}

func prefetchGroupRun(group unsafe.Pointer, groups uintptr) {}
