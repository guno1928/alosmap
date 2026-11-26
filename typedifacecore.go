package alosmap

import (
	"math/bits"
	"sync/atomic"
	"unsafe"
)

const typedHalfWordBytes = 4

func typedKeyWords(base unsafe.Pointer, length int) (uint64, uint64) {
	switch {
	case length >= hashMidStringMin:
		return readUint64(base, 0), readUint64(base, length-typedWordBytes)
	case length >= hashShortStringMin:
		return uint64(readUint32(base, 0)), uint64(readUint32(base, length-typedHalfWordBytes))
	default:
		return uint64(*(*byte)(base)) | uint64(*(*byte)(unsafe.Add(base, length>>1)))<<typedByteBits | uint64(*(*byte)(unsafe.Add(base, length-1)))<<(2*typedByteBits), 0
	}
}

func typedInlineText(length int) bool {
	return uint(length-1) < typedIfaceKeyBytes
}

func typedLiveState(live bool) uint8 {
	if live {
		return typedStateLive
	}
	return typedStateDead
}

func (m *TypedMap[K, V]) ifaceRead(key K, consume, settle bool) (V, uint8) {
	var zero V
	var h uint64
	var base unsafe.Pointer
	length := 0
	inline := false
	switch {
	case unsafe.Sizeof(key) == unsafe.Sizeof(int64(0)) && m.keyKind == keyKindInt64:
		h = hashInt64(m.seed64, *(*int64)(unsafe.Pointer(&key)))
	case unsafe.Sizeof(key) == unsafe.Sizeof("") && m.keyKind == keyKindString:
		text := *(*string)(unsafe.Pointer(&key))
		length, base = len(text), unsafe.Pointer(unsafe.StringData(text))
		if !m.ifaceKeyed() || !typedInlineText(length) {
			return m.ifaceReadProbe(key, consume, settle)
		}
		inline = true
		if length >= hashMidStringMin {
			h = hashMidString(m.seed64, base, length)
		} else if length >= hashShortStringMin {
			h = hashShortString(m.seed64, base, length)
		} else {
			h = hashTinyString(m.seed64, base, length)
		}
	default:
		return m.ifaceReadProbe(key, consume, settle)
	}
	handle := atomic.LoadPointer(m.entryCell(h & m.shardMask))
	shift := uintptr(handle) & typedHandleMask
	g := unsafe.Add(unsafe.Add(handle, -int(shift)), int(h>>shift)*typedGroupBytes)
	ctrl := atomic.LoadUint64((*uint64)(g))
	if match := typedZeroBytes(ctrl ^ typedFingerprint(h)*typedCtrlOnes); match != 0 {
		if e := (*typedEntry[K])(atomic.LoadPointer((*unsafe.Pointer)(unsafe.Add(g, typedSlotBias+bits.TrailingZeros64(match))))); e != nil {
			timed := m.timed.Load()
			if p := atomic.LoadPointer(e.ptrCell()); !typedReservedPointer(p) {
				var same bool
				if inline {
					entry := (*typedIfaceKeyEntry)(unsafe.Pointer(e))
					if len(entry.iface.entry.key) == length {
						lo, hi := typedKeyWords(base, length)
						entryLo, entryHi := typedKeyWords(unsafe.Pointer(&entry.keyBuf), length)
						same = entryLo == lo && entryHi == hi
					}
				} else {
					same = e.key == key
				}
				if same {
					v := m.ifaceCompose(e, p)
					if timed && typedExpired(m.deadlineCell(e).Load(), m.now()) {
						return m.ifaceExpiring(e, v)
					}
					return v, typedStateLive
				}
			} else {
				return m.ifaceReadReserved(e, key, consume, settle)
			}
		}
	} else if ctrl>>typedOverflowShift == 0 {
		return zero, typedStateDead
	}
	return m.ifaceReadCold(key, consume, settle)
}

//go:noinline
func (m *TypedMap[K, V]) ifaceReadReserved(e *typedEntry[K], key K, consume, settle bool) (V, uint8) {
	if e.key == key {
		if v, state := m.ifaceSettle(e, consume); state != typedStateSealed {
			return v, state
		}
	}
	return m.ifaceReadCold(key, consume, settle)
}

//go:noinline
func (m *TypedMap[K, V]) ifaceReadProbe(key K, consume, settle bool) (V, uint8) {
	if !settle {
		var zero V
		return zero, typedStateSealed
	}
	v, live := m.lookup(key, consume)
	return v, typedLiveState(live)
}

func (m *TypedMap[K, V]) ifaceReadCold(key K, consume, settle bool) (V, uint8) {
	if settle {
		v, live := m.lookupCold(key, consume)
		return v, typedLiveState(live)
	}
	var zero V
	return zero, typedStateSealed
}

func (m *TypedMap[K, V]) ifaceCompose(e *typedEntry[K], p unsafe.Pointer) V {
	words := typedIfaceWords{typ: *m.typeCell(e), data: p}
	return *(*V)(unsafe.Pointer(&words))
}

func (m *TypedMap[K, V]) ifaceExpiring(e *typedEntry[K], v V) (V, uint8) {
	v, live := m.readExpiring(e, v)
	return v, typedLiveState(live)
}

func (m *TypedMap[K, V]) ifaceSettle(e *typedEntry[K], consume bool) (V, uint8) {
	var zero V
	if !m.isMeta(e) {
		return zero, typedStateSealed
	}
	v, state := m.readEntry(e, typedNowUnread, consume)
	if state != typedStateLive {
		return zero, state
	}
	return v, state
}

func (m *TypedMap[K, V]) ifaceReadCell(e *typedEntry[K], timed bool, now int64) (V, uint8, bool) {
	var zero V
	p := atomic.LoadPointer(e.ptrCell())
	if p == typedSealPointer() {
		return zero, typedStateSealed, true
	}
	if p == typedBuriedPointer() {
		return zero, typedStateDead, true
	}
	if p == typedMetaPointer() {
		return zero, typedStateLive, false
	}
	v := m.ifaceValue(e, p)
	if m.pastDeadline(e, timed, now) && m.expired(e, now) {
		return v, typedStateDead, true
	}
	return v, typedStateLive, true
}

//go:noinline
func (m *TypedMap[K, V]) ifaceSealCell(e *typedEntry[K]) V {
	return m.ifaceSeal(e)
}

//go:noinline
func (m *TypedMap[K, V]) ifaceRemoveCell(s *typedShard, e *typedEntry[K], h uint64) V {
	prev := m.ifaceSeal(e)
	m.parkSpareLocked(s, e, h)
	return prev
}

func (m *TypedMap[K, V]) ifaceRemoveMatchingLocked(s *typedShard, t typedTable, pos, h uint64, e *typedEntry[K], old V) bool {
	if !m.ifaceReplaceMatching(e, old, typedSealPointer()) {
		return false
	}
	m.parkSpareLocked(s, e, h)
	m.vacateHashedLocked(s, t, pos, h)
	return true
}

func (m *TypedMap[K, V]) parkSpareLocked(s *typedShard, e *typedEntry[K], h uint64) {
	if !s.timed && !m.bounded {
		s.spare, s.spareHash = unsafe.Pointer(e), h
	}
}

//go:noinline
func (m *TypedMap[K, V]) ifaceSwapCell(e *typedEntry[K], val V) V {
	return m.ifaceValue(e, atomic.SwapPointer(e.ptrCell(), ifaceData(val)))
}

//go:noinline
func (m *TypedMap[K, V]) ifaceRefresh(e *typedEntry[K], val V, seenDeadline, deadline, now int64) bool {
	return e != nil && m.ifaceHolds(e, val) && m.refreshInPlace(e, seenDeadline, deadline, now)
}

func (m *TypedMap[K, V]) ifaceVisitEntry(shardIndex uint64, e *typedEntry[K], now int64, visitor func(key K, value V) bool) bool {
	timed := m.timed.Load()
	if v, live := m.ifaceLoad(e); live {
		return (timed && m.expired(e, now)) || visitor(e.key, v)
	}
	v, live := m.scanSlow(shardIndex, e, now)
	return !live || visitor(e.key, v)
}

func (m *TypedMap[K, V]) scanIface(shardIndex uint64, t typedTable, seq uint64, now int64, c typedScanCursor, visitor func(key K, value V) bool) bool {
	s := &m.shards[shardIndex]
	var clusterBuf [typedScanInline]*typedEntry[K]
	cluster := clusterBuf[:0]
	var batch typedScanBatch
	var seen [typedScanBatchEntries]*typedEntry[K]
	for c.step <= t.mask {
		groups := t.gatherScan(c.group(t), t.mask+1-c.step, &batch)
		n := int(batch.ends[groups-1])
		for i, slot := range batch.slots[:n] {
			seen[i] = (*typedEntry[K])(atomic.LoadPointer(t.slot(batch.base + uint64(slot))))
		}
		if s.vacated.Load() != seq {
			return m.scanMoving(shardIndex, t, now, c, cluster, typedCtrlHigh, visitor)
		}
		timed := m.timed.Load()
		for _, e := range seen[:n] {
			if e == nil {
				continue
			}
			if v, live := m.ifaceLoad(e); live && m.unexpiredAt(e, timed, now) {
				if !visitor(e.key, v) {
					return false
				}
				continue
			}
			if !m.ifaceVisitEntry(shardIndex, e, now, visitor) {
				return false
			}
		}
		cluster = carryCluster(cluster, &c, &batch, seen[:n])
		c.step += uint64(groups)
	}
	return true
}
