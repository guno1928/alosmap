package alosmap

import (
	"math/bits"
	"strings"
	"sync/atomic"
	"unsafe"
)

type typedIfaceEntry[K comparable] struct {
	entry typedPtrEntry[K]
	typ   unsafe.Pointer
}

type typedIfaceHashedEntry[K comparable] struct {
	hashed typedPtrHashedEntry[K]
	typ    unsafe.Pointer
}

type typedIfaceTimedEntry[K comparable] struct {
	iface    typedIfaceEntry[K]
	deadline atomic.Int64
}

type typedIfaceHashedTimedEntry[K comparable] struct {
	iface    typedIfaceHashedEntry[K]
	deadline atomic.Int64
}

const (
	typedIfaceKeyBytes     = 16
	typedPublishBackoffMin = 2
	typedPublishBackoffMax = 16
)

type typedIfaceKeyEntry struct {
	iface  typedIfaceEntry[string]
	keyBuf [typedIfaceKeyBytes]byte
}

type typedIfaceKeyTimedEntry struct {
	keyed    typedIfaceKeyEntry
	deadline atomic.Int64
}

type typedIfaceWords struct {
	typ  unsafe.Pointer
	data unsafe.Pointer
}

type typedIfaceHooks struct {
	cloneKeys  bool
	equal      func(left, right any) bool
	cloneValue ValueCloneFunc
	trackBytes bool
}

func typedIfaceLayout[K comparable](bare bool) (plainStride, typeOff, timedOff, timedStride uintptr) {
	if bare {
		return unsafe.Sizeof(typedIfaceEntry[K]{}), unsafe.Offsetof(typedIfaceEntry[K]{}.typ),
			unsafe.Offsetof(typedIfaceTimedEntry[K]{}.deadline), unsafe.Sizeof(typedIfaceTimedEntry[K]{})
	}
	return unsafe.Sizeof(typedIfaceHashedEntry[K]{}), unsafe.Offsetof(typedIfaceHashedEntry[K]{}.typ),
		unsafe.Offsetof(typedIfaceHashedTimedEntry[K]{}.deadline), unsafe.Sizeof(typedIfaceHashedTimedEntry[K]{})
}

func typedIfaceKeyLayout() (plainStride, timedOff, timedStride uintptr) {
	return unsafe.Sizeof(typedIfaceKeyEntry{}), unsafe.Offsetof(typedIfaceKeyTimedEntry{}.deadline), unsafe.Sizeof(typedIfaceKeyTimedEntry{})
}

func newTypedIface[K comparable, V any](cfg config, hooks typedIfaceHooks) *TypedMap[K, V] {
	m := newTypedFromConfig[K, V](cfg)
	m.iface = hooks
	if m.ifaceKeyed() {
		m.plainStride, m.timedOff, m.timedStride = typedIfaceKeyLayout()
		if m.bounded {
			m.timedStride += typedStampBytes
			m.plainStride = m.timedStride
		}
	}
	return m
}

func (m *TypedMap[K, V]) ifaceKeyed() bool {
	return m.iface.cloneKeys && m.keyKind == keyKindString
}

func (m *TypedMap[K, V]) isIface() bool {
	var zero V
	return unsafe.Sizeof(zero) == unsafe.Sizeof(typedIfaceWords{}) && m.interfaceValue
}

func ifaceData[V any](v V) unsafe.Pointer {
	return (*typedIfaceWords)(unsafe.Pointer(&v)).data
}

func ifaceType[V any](v V) unsafe.Pointer {
	return (*typedIfaceWords)(unsafe.Pointer(&v)).typ
}

func ifaceFrom[V any](typ, data unsafe.Pointer) V {
	words := typedIfaceWords{typ: typ, data: data}
	return *(*V)(unsafe.Pointer(&words))
}

func (m *TypedMap[K, V]) typeCell(e *typedEntry[K]) *unsafe.Pointer {
	return (*unsafe.Pointer)(unsafe.Add(unsafe.Pointer(e), m.ifaceTypeOff))
}

func (m *TypedMap[K, V]) ifaceValue(e *typedEntry[K], p unsafe.Pointer) V {
	var words typedIfaceWords
	if !typedReservedPointer(p) {
		words = typedIfaceWords{typ: *m.typeCell(e), data: p}
	}
	return *(*V)(unsafe.Pointer(&words))
}

func (m *TypedMap[K, V]) ifaceFits(e *typedEntry[K], val V) bool {
	return *m.typeCell(e) == ifaceType(val)
}

func (m *TypedMap[K, V]) ifaceLoad(e *typedEntry[K]) (V, bool) {
	var words typedIfaceWords
	p := atomic.LoadPointer(e.ptrCell())
	live := !typedReservedPointer(p)
	if live {
		words = typedIfaceWords{typ: *m.typeCell(e), data: p}
	}
	return *(*V)(unsafe.Pointer(&words)), live
}

func (m *TypedMap[K, V]) ifaceLive(e *typedEntry[K]) bool {
	return !typedReservedPointer(atomic.LoadPointer(e.ptrCell()))
}

func (m *TypedMap[K, V]) ifaceSealed(e *typedEntry[K]) bool {
	return atomic.LoadPointer(e.ptrCell()) == typedSealPointer()
}

func (m *TypedMap[K, V]) ifaceHolds(e *typedEntry[K], val V) bool {
	return atomic.LoadPointer(e.ptrCell()) == ifaceData(val) && m.ifaceFits(e, val)
}

func (m *TypedMap[K, V]) ifaceInit(e *typedEntry[K], key K, val *V) {
	e.key = m.inlineKey(e, key)
	*m.typeCell(e) = ifaceType(*val)
	*e.ptrCell() = ifaceData(*val)
}

func (m *TypedMap[K, V]) reviveSpareLocked(s *typedShard, t typedTable, pos uint64, h uint64, key K, val V, md *typedMeta) bool {
	e := (*typedEntry[K])(s.spare)
	if md != nil || m.iface.cloneValue != nil || s.timed || e.key != key || !m.ifaceFits(e, val) {
		return false
	}
	s.spare = nil
	atomic.StorePointer(t.slot(pos), unsafe.Pointer(e))
	t.occupy(pos, h)
	atomic.StorePointer(e.ptrCell(), ifaceData(val))
	s.count.Add(1)
	return true
}

func ownedKey[K comparable](text string) K {
	return *(*K)(unsafe.Pointer(&text))
}

func (m *TypedMap[K, V]) inlineKey(e *typedEntry[K], key K) K {
	if !m.ifaceKeyed() {
		return key
	}
	text := *(*string)(unsafe.Pointer(&key))
	if len(text) > typedIfaceKeyBytes || len(text) == 0 {
		return key
	}
	buf := &(*typedIfaceKeyEntry)(unsafe.Pointer(e)).keyBuf
	return ownedKey[K](unsafe.String(&buf[0], copy(buf[:], text)))
}

func (m *TypedMap[K, V]) heapKey(key K) K {
	if !m.ifaceKeyed() {
		return key
	}
	text := *(*string)(unsafe.Pointer(&key))
	if len(text) > typedIfaceKeyBytes || len(text) == 0 {
		return key
	}
	return ownedKey[K](strings.Clone(text))
}

func (m *TypedMap[K, V]) ifacePublish(e *typedEntry[K], old, next unsafe.Pointer, timed bool) (unsafe.Pointer, bool) {
	cell := e.ptrCell()
	backoff := typedPublishBackoffMin
	for !typedReservedPointer(old) && (!timed || m.permanent(e)) {
		if atomic.CompareAndSwapPointer(cell, old, next) {
			m.touch(e)
			return old, true
		}
		for range backoff {
			spinPause()
		}
		backoff = min(backoff*2, typedPublishBackoffMax)
		old = atomic.LoadPointer(cell)
	}
	return nil, false
}

func (m *TypedMap[K, V]) ifaceWrite(key K, typ, next unsafe.Pointer) (e *typedEntry[K], slot *unsafe.Pointer, old unsafe.Pointer, h uint64, done bool) {
	var base unsafe.Pointer
	length := 0
	inline := false
	switch {
	case unsafe.Sizeof(key) == unsafe.Sizeof(int64(0)) && m.keyKind == keyKindInt64:
		h = hashInt64(m.seed64, *(*int64)(unsafe.Pointer(&key)))
	case unsafe.Sizeof(key) == unsafe.Sizeof("") && m.keyKind == keyKindString:
		text := *(*string)(unsafe.Pointer(&key))
		length, base = len(text), unsafe.Pointer(unsafe.StringData(text))
		inline = m.ifaceKeyed() && typedInlineText(length)
		if length >= hashMidStringMin && length <= hashMidStringMax {
			h = hashMidString(m.seed64, base, length)
		} else if length >= hashShortStringMin && length < hashMidStringMin {
			h = hashShortString(m.seed64, base, length)
		} else if length >= hashTinyStringMin && length < hashShortStringMin {
			h = hashTinyString(m.seed64, base, length)
		} else {
			h = hashString(m.seed64, text)
		}
	default:
		h = m.hash(key)
	}
	handle := atomic.LoadPointer(m.entryCell(h & m.shardMask))
	shift := uintptr(handle) & typedHandleMask
	g := unsafe.Add(unsafe.Add(handle, -int(shift)), int(h>>shift)*typedGroupBytes)
	ctrl := atomic.LoadUint64((*uint64)(g))
	if match := typedZeroBytes(ctrl ^ typedFingerprint(h)*typedCtrlOnes); match != 0 {
		slot = (*unsafe.Pointer)(unsafe.Add(g, typedSlotBias+bits.TrailingZeros64(match)))
		if e = (*typedEntry[K])(atomic.LoadPointer(slot)); e != nil {
			cell := e.ptrCell()
			timed := m.timed.Load()
			old = atomic.LoadPointer(cell)
			live := !typedReservedPointer(old)
			fits := live && *m.typeCell(e) == typ
			var same bool
			if inline && live {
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
				if !fits {
					return e, slot, old, h, false
				}
				if (!timed || m.permanent(e)) && atomic.CompareAndSwapPointer(cell, old, next) {
					m.touch(e)
					return e, slot, old, h, true
				}
				spinPause()
				old, done = m.ifacePublish(e, atomic.LoadPointer(cell), next, timed)
				return e, slot, old, h, done
			}
		}
	} else if ctrl>>typedOverflowShift == 0 {
		return nil, nil, nil, h, false
	}
	if e = m.probe(handle, h, key); e == nil {
		return nil, nil, nil, h, false
	}
	timed := m.timed.Load()
	if old = atomic.LoadPointer(e.ptrCell()); typedReservedPointer(old) || *m.typeCell(e) != typ {
		return e, nil, old, h, false
	}
	old, done = m.ifacePublish(e, old, next, timed)
	return e, nil, old, h, done
}

func (m *TypedMap[K, V]) ifaceStoreKey(key K, val V) {
	e, slot, _, h, done := m.ifaceWrite(key, ifaceType(val), ifaceData(val))
	if done {
		return
	}
	if e != nil {
		if _, _, exchanged := m.exchangeFound(e, h, slot, val, typedNever, typedNowUnread, typedNowUnread); exchanged {
			return
		}
	}
	m.storeLocked(h, key, &val, nil, typedNever, typedNowUnread, typedNowUnread)
}

func (m *TypedMap[K, V]) ifaceSwapKey(key K, val V) (V, bool) {
	typ := ifaceType(val)
	_, _, old, h, done := m.ifaceWrite(key, typ, ifaceData(val))
	if done {
		return ifaceFrom[V](typ, old), true
	}
	var md *typedMeta
	if m.iface.cloneValue != nil {
		md = m.precloned(&val, nil, typedNever)
	}
	return m.swapLocked(h, key, val, md, typedNever, typedNowUnread, typedNowUnread)
}

func (m *TypedMap[K, V]) ifaceComputeFast(e *typedEntry[K], fn func(oldValue V, loaded bool) (newValue V, op ComputeOp), timed bool, step *computeStep[V]) (V, bool, bool) {
	for attempt := 0; attempt < computeFastAttempts; attempt++ {
		old, live := m.ifaceLoad(e)
		if !live || (timed && !m.permanent(e)) {
			break
		}
		newValue, op := fn(old, true)
		if op == CancelOp {
			return old, true, true
		}
		if op != UpdateOp || !m.ifaceFits(e, newValue) {
			step.record(old, typedWideToken{}, newValue, op)
			break
		}
		if atomic.CompareAndSwapPointer(e.ptrCell(), ifaceData(old), ifaceData(newValue)) {
			m.touch(e)
			return newValue, true, true
		}
	}
	var zero V
	return zero, false, false
}

func (m *TypedMap[K, V]) ifaceReplaceMatching(e *typedEntry[K], old V, next unsafe.Pointer) bool {
	cell := e.ptrCell()
	for {
		current := atomic.LoadPointer(cell)
		if typedReservedPointer(current) || !m.ifaceEqual(m.ifaceValue(e, current), old) {
			return false
		}
		if atomic.CompareAndSwapPointer(cell, current, next) {
			return true
		}
	}
}

func (m *TypedMap[K, V]) ifaceEqual(left, right V) bool {
	if equal := m.iface.equal; equal != nil {
		return equal(any(left), any(right))
	}
	return interfaceValuesEqual(any(left), any(right))
}

func (m *TypedMap[K, V]) ifaceTryCompareAndSwap(e *typedEntry[K], old, new V, timed bool) (swapped, decided bool) {
	for {
		current, live := m.ifaceLoad(e)
		if !live || (timed && !m.permanent(e)) || !m.ifaceFits(e, new) {
			return false, false
		}
		if !m.ifaceEqual(current, old) {
			return false, true
		}
		if atomic.CompareAndSwapPointer(e.ptrCell(), ifaceData(current), ifaceData(new)) {
			m.touch(e)
			return true, true
		}
	}
}

func (m *TypedMap[K, V]) ifaceKey(key K) K {
	if !m.ifaceKeyed() {
		return key
	}
	text := *(*string)(unsafe.Pointer(&key))
	if len(text) <= typedIfaceKeyBytes {
		return key
	}
	return ownedKey[K](strings.Clone(text))
}

func (m *TypedMap[K, V]) trackedKeySize(key K) int64 {
	if unsafe.Sizeof(key) == unsafe.Sizeof("") && m.keyKind == keyKindString {
		return int64(len(*(*string)(unsafe.Pointer(&key))))
	}
	return int64(unsafe.Sizeof(key))
}

func (m *TypedMap[K, V]) markPopulated() {
	if !m.populated.Load() {
		m.populated.Store(true)
	}
}

func (m *TypedMap[K, V]) heldKeyBytes(shardIndex uint64) int64 {
	var total int64
	if !m.isIface() {
		return total
	}
	m.viewAt(shardIndex).visitEntries(func(p unsafe.Pointer) {
		e := (*typedEntry[K])(p)
		if e == nil {
			return
		}
		if held := atomic.LoadPointer(e.ptrCell()); held != typedSealPointer() && held != typedBuriedPointer() {
			total += m.trackedKeySize(e.key)
		}
	})
	return total
}

func (m *TypedMap[K, V]) retrackMeta(s *typedShard, e *typedEntry[K], next *typedMeta) {
	if s.stats == nil {
		return
	}
	delta := next.tracked
	if prev := e.metaCell().Load(); prev != nil {
		delta -= prev.tracked
	}
	if delta != 0 {
		s.stats.trackedValueBytes.Add(delta)
	}
}

func (m *TypedMap[K, V]) ifaceSeal(e *typedEntry[K]) V {
	p := atomic.SwapPointer(e.ptrCell(), typedSealPointer())
	if p == typedMetaPointer() {
		m.untrackSealedMeta(e)
	}
	return m.ifaceValue(e, p)
}

func (m *TypedMap[K, V]) untrackSealedMeta(e *typedEntry[K]) {
	s := &m.shards[*e.hashCell()&m.shardMask]
	if s.stats == nil {
		return
	}
	if tracked := e.metaCell().Load().tracked; tracked != 0 {
		s.stats.trackedValueBytes.Add(-tracked)
	}
}

func (m *TypedMap[K, V]) precloned(val *V, md *typedMeta, deadline int64) *typedMeta {
	md = m.clonedMeta(val, md, deadline)
	md.precloned = true
	return md
}

func (m *TypedMap[K, V]) clonedMeta(val *V, md *typedMeta, deadline int64) *typedMeta {
	cloned, tracked := m.iface.cloneValue(any(*val))
	v, ok := cloned.(V)
	if !ok && cloned != nil {
		panic(typedClonerWrongType)
	}
	*val = v
	if md == nil {
		md = m.allocTypedMeta()
		md.expiring = deadline != typedNever
		presetInt64(&md.expireAt, deadline)
	}
	md.tracked = 0
	if m.iface.trackBytes {
		md.tracked = tracked
	}
	return md
}

func (m *TypedMap[K, V]) resetTrackedLocked(s *typedShard) {
	if s.stats == nil {
		return
	}
	s.stats.trackedValueBytes.Store(0)
}

func (m *TypedMap[K, V]) ifaceSealTableLocked(t typedTable) {
	t.visitEntries(func(p unsafe.Pointer) {
		atomic.StorePointer((*typedEntry[K])(p).ptrCell(), typedSealPointer())
	})
}

func (m *TypedMap[K, V]) ifaceAlloc(count int) unsafe.Pointer {
	switch {
	case m.ifaceKeyed():
		return unsafe.Pointer(unsafe.SliceData(make([]typedIfaceKeyEntry, count)))
	case m.bare:
		return unsafe.Pointer(unsafe.SliceData(make([]typedIfaceEntry[K], count)))
	default:
		return unsafe.Pointer(unsafe.SliceData(make([]typedIfaceHashedEntry[K], count)))
	}
}

func (m *TypedMap[K, V]) ifaceAllocTimed(count int) unsafe.Pointer {
	switch {
	case m.ifaceKeyed():
		return unsafe.Pointer(unsafe.SliceData(make([]typedIfaceKeyTimedEntry, count)))
	case m.bare:
		return unsafe.Pointer(unsafe.SliceData(make([]typedIfaceTimedEntry[K], count)))
	default:
		return unsafe.Pointer(unsafe.SliceData(make([]typedIfaceHashedTimedEntry[K], count)))
	}
}

func (m *TypedMap[K, V]) ifaceAllocStampedTimed(count int) unsafe.Pointer {
	switch {
	case m.ifaceKeyed():
		return allocStamped[typedIfaceKeyTimedEntry](count)
	case m.bare:
		return allocStamped[typedIfaceTimedEntry[K]](count)
	default:
		return allocStamped[typedIfaceHashedTimedEntry[K]](count)
	}
}
