package alosmap

import (
	"encoding/binary"
	"hash/maphash"
	"math"
	"math/bits"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
	"weak"

	"github.com/guno1928/turbo"
)

// TypedMap is a concurrent map keyed by K with values of type V stored inline.
//
// Unlike the any-valued Map, values are not boxed into an interface: V is held in
// an atomic machine word inside each entry, so Store performs no per-value heap
// allocation and Load returns V directly. Reads and updates of existing keys are
// lock-free; inserts and deletes take a short per-shard lock.
//
// V may be any type. Pointer-free values of up to 8 bytes live in one atomic
// word, and single pointers (pointers, maps, channels, funcs) in one GC-visible
// pointer word. Other values of up to 64 bytes (strings, slices, interfaces,
// small structs and arrays) are stored inline in one value buffer per entry: a
// writer first parks a copy of the current value in a per-processor spare
// buffer and publishes that in the entry's version word, then rewrites the
// entry in place, so updates of an existing key never allocate and Load neither
// waits for a writer nor observes a half-written value. Values larger than 64 bytes are kept in an immutable heap
// copy that each update replaces atomically, costing one allocation per update
// while Load copies the value without allocating.
// CompareAndSwap and CompareAndDelete panic when V is not comparable.
type TypedMap[K comparable, V any] struct {
	tables         unsafe.Pointer
	shardMask      uint64
	seed64         uint64
	plainStride    uintptr
	keyKind        uint8
	valPtr         bool
	padPlain       bool
	bare           bool
	flat           bool
	wide           bool
	incomparable   bool
	interfaceValue bool
	bitwiseEqual   bool
	customClock    bool
	bounded        bool
	timed          atomic.Bool
	timedOff       uintptr
	seed           maphash.Seed
	handles        []unsafe.Pointer
	entryTables    unsafe.Pointer
	entryHandles   []unsafe.Pointer
	shards         []typedShard

	timedStride     uintptr
	timedMu         sync.Mutex
	cleanupInterval time.Duration
	cleanerStarted  atomic.Bool
	cleanupClosed   atomic.Bool
	janitor         *typedJanitor
	wideLayout      typedWideLayout
	spares          typedWideSpares[V]
	bound           typedBound
	iface           typedIfaceHooks
	ifaceTypeOff    uintptr
	groupLoad       int
	cleanupRuns     atomic.Int64
	cleanupSkips    atomic.Int64
	populated       atomic.Bool
}

type typedShard struct {
	mu          sync.Mutex
	count       atomic.Int64
	vacated     atomic.Uint64
	floor       int
	used        int
	next        unsafe.Pointer
	epoch       atomic.Uint32
	pending     bool
	timed       bool
	meta        bool
	chunk       unsafe.Pointer
	chunkLen    int32
	off         int32
	spare       unsafe.Pointer
	depth       int32
	firstChunk  int32
	spareHash   uint64
	chunked     int
	minDeadline atomic.Int64
	buried      int
	stats       *typedShardStats
}

type typedShardStats struct {
	resizes           atomic.Int64
	writerSpins       atomic.Int64
	expiredDeletes    atomic.Int64
	hitDeletes        atomic.Int64
	trackedValueBytes atomic.Int64
}

type typedJanitor struct {
	stop chan struct{}
	done chan struct{}
	once sync.Once
}

type typedEntry[K comparable] struct {
	key K
	val atomic.Uint64
}

type typedPtrEntry[K comparable] struct {
	key K
	_   [0]atomic.Uint64
	val unsafe.Pointer
}

type typedHashedEntry[K comparable] struct {
	entry typedEntry[K]
	hashw uint64
}

type typedPtrHashedEntry[K comparable] struct {
	entry typedPtrEntry[K]
	hashw uint64
}

type typedPadEntry[K comparable] struct {
	hashed typedHashedEntry[K]
	_      uint64
}

type typedPtrPadEntry[K comparable] struct {
	hashed typedPtrHashedEntry[K]
	_      uint64
}

type typedMetaEntry[K comparable] struct {
	hashed typedHashedEntry[K]
	meta   atomic.Pointer[typedMeta]
}

type typedPtrMetaEntry[K comparable] struct {
	hashed typedPtrHashedEntry[K]
	meta   atomic.Pointer[typedMeta]
}

type typedTimedEntry[K comparable] struct {
	entry    typedEntry[K]
	deadline atomic.Int64
}

type typedPtrTimedEntry[K comparable] struct {
	entry    typedPtrEntry[K]
	deadline atomic.Int64
}

type typedHashedTimedEntry[K comparable] struct {
	hashed   typedHashedEntry[K]
	deadline atomic.Int64
}

type typedPtrHashedTimedEntry[K comparable] struct {
	hashed   typedPtrHashedEntry[K]
	deadline atomic.Int64
}

const (
	typedNever             int64 = math.MaxInt64
	typedExpiredDeadline   int64 = math.MinInt64
	typedDeletedDeadline   int64 = typedExpiredDeadline + 1
	typedLowestDeadline    int64 = typedDeletedDeadline + 1
	typedSweepRebuildRatio       = 2
)

const (
	typedSealBits          uint64  = 0xd1b54a32d192ed03
	typedMetaBits          uint64  = typedSealBits + 1
	typedSentinelCount             = 3
	typedHandleAlign               = 64
	typedHandleMask        uintptr = typedHandleAlign - 1
	typedHandleBytes               = unsafe.Sizeof(unsafe.Pointer(nil))
	typedByteBits                  = 8
	typedWordBytes                 = 8
	typedSlotPad                   = typedWordBytes - unsafe.Sizeof(uintptr(0))
	typedSlotBias                  = 1 + int(typedSlotPad)
	typedGroupSlots                = 7
	typedGroupWords                = typedGroupSlots + 1
	typedGroupBytes                = typedGroupWords * typedWordBytes
	typedMinGroups                 = 2
	typedShardBoost                = 2
	typedHeaderedMinGroups         = 16
	typedLargeTableGroups          = 512
	typedPresizeGroupLoad          = 4
	typedMaxGroupLoad              = 6
	typedMinGroupLoad              = typedPresizeGroupLoad + 1
	typedGrowthFactor              = 4
	typedPrefetchGroups            = 2
	typedLockSpins                 = 16
	typedDefaultChunk              = 8
	typedBusySpins                 = 4096
	typedSettleAttempts            = 64
	typedOffLockGroups             = 64
	typedShrinkGroupRatio          = 8
	typedShrinkProbeMask           = 63
	typedFingerprintShift          = 25
	typedFingerprintMask   uint64  = 0x7f
	typedFullBit           uint64  = 0x80
	typedCtrlByteMask      uint64  = 0xff
	typedCtrlOnes          uint64  = 0x0001010101010101
	typedCtrlHigh          uint64  = 0x0080808080808080
	typedOverflowShift             = 56
	typedOverflowUp        uint64  = 1 << typedOverflowShift
	typedOverflowDown      uint64  = ^(typedOverflowUp - 1)
	typedOverflowMax       uint64  = typedCtrlByteMask << typedOverflowShift
	typedPadAlign                  = 16
	typedPadBytes                  = 8
	typedScanInline                = 64
	typedScanBatchGroups           = 16
	typedScanBatchSlots            = typedScanBatchGroups * typedGroupWords
	typedScanBatchEntries          = typedScanBatchGroups * typedGroupSlots
	typedScanSlotIndexMask         = typedScanBatchSlots - 1
	typedScanAheadGroups           = 32
	typedPrefetchMinMask           = 511
	typedGroupFullMask             = 1<<typedGroupSlots - 1
	typedFullBitsGather    uint64  = 0x0002040810204080
)

const (
	typedStateLive uint8 = iota
	typedStateDead
	typedStateSealed
	typedStatePromoted
)

var typedSentinels [typedSentinelCount]byte

type typedSlot struct {
	_ [typedSlotPad]byte
	p unsafe.Pointer
}

type typedGroup struct {
	ctrl  atomic.Uint64
	slots [typedGroupSlots]typedSlot
}

type typedTailGroup struct {
	slots [typedGroupSlots]typedSlot
	ctrl  atomic.Uint64
}

type typedTable struct {
	base   unsafe.Pointer
	mask   uint64
	shift  uint
	inline bool
}

func alignedTypedHead(groups int) unsafe.Pointer {
	head := unsafe.Pointer(unsafe.SliceData(make([]typedGroup, groups)))
	if uintptr(head)&typedHandleMask != 0 {
		return nil
	}
	return head
}

func alignedTypedTail(groups int) unsafe.Pointer {
	tail := unsafe.Pointer(unsafe.SliceData(make([]typedTailGroup, groups+1)))
	if uintptr(tail)&typedHandleMask != typedWordBytes {
		return nil
	}
	return unsafe.Add(tail, typedGroupSlots*typedWordBytes)
}

func newTypedTable(groups int) unsafe.Pointer {
	var base unsafe.Pointer
	if groups >= typedHeaderedMinGroups && groups < typedLargeTableGroups {
		if base = alignedTypedTail(groups); base == nil {
			base = alignedTypedHead(groups)
		}
	} else if base = alignedTypedHead(groups); base == nil {
		base = alignedTypedTail(groups)
	}
	if base == nil {
		base = alignedTypedHead(max(groups, typedLargeTableGroups))
	}
	if base == nil {
		panic("alosmap: runtime returned a misaligned table allocation")
	}
	return unsafe.Add(base, 64-bits.TrailingZeros64(uint64(groups)))
}

func decodeTypedTable(handle unsafe.Pointer) typedTable {
	shift := uintptr(handle) & typedHandleMask
	return typedTable{
		base:  unsafe.Add(handle, -int(shift)),
		mask:  ^uint64(0) >> shift,
		shift: uint(shift),
	}
}

func typedZeroBytes(word uint64) uint64 {
	return (word - typedCtrlOnes) &^ word & typedCtrlHigh
}

func typedFingerprint(h uint64) uint64 {
	return h>>typedFingerprintShift&typedFingerprintMask | typedFullBit
}

func typedSlotPos(group, bit uint64) uint64 {
	return group*typedGroupWords + uint64(bits.TrailingZeros64(bit)+1)/typedByteBits
}

func typedCtrlByteShift(pos uint64) uint64 {
	return (pos%typedGroupWords - 1) * typedByteBits
}

func (t typedTable) groups() int {
	return int(t.mask) + 1
}

func (t typedTable) words() uint64 {
	return (t.mask + 1) * typedGroupWords
}

func (t typedTable) ctrl(group uint64) *atomic.Uint64 {
	return (*atomic.Uint64)(unsafe.Add(t.base, uintptr(group)*typedGroupBytes))
}

func (t typedTable) slot(pos uint64) *unsafe.Pointer {
	return (*unsafe.Pointer)(unsafe.Add(t.base, uintptr(pos)*typedWordBytes+typedSlotPad))
}

func (t typedTable) posOf(slot *unsafe.Pointer) uint64 {
	offset := uintptr(unsafe.Pointer(slot)) - uintptr(t.base) - typedSlotPad
	if slot == nil || uint64(offset) >= t.words()*typedWordBytes {
		return 0
	}
	return uint64(offset) / typedWordBytes
}

func (t typedTable) owns(found unsafe.Pointer, slot *unsafe.Pointer, pos uint64) bool {
	if t.flat() {
		return t.holds(found)
	}
	return pos != 0 && atomic.LoadPointer(slot) == found
}

func (t typedTable) entryAt(pos uint64) unsafe.Pointer {
	if pos%typedGroupWords == 0 {
		return nil
	}
	return atomic.LoadPointer(t.slot(pos))
}

func (t typedTable) stepOverflow(h, group, delta uint64) {
	for home := h >> t.shift; home != group; home = (home + 1) & t.mask {
		if c := t.ctrl(home); c.Load() < typedOverflowMax {
			c.Store(c.Load() + delta)
		}
	}
}

func (t typedTable) occupy(pos, h uint64) {
	group := pos / typedGroupWords
	c := t.ctrl(group)
	c.Store(c.Load() | typedFingerprint(h)<<typedCtrlByteShift(pos))
	t.stepOverflow(h, group, typedOverflowUp)
}

func (t typedTable) release(pos, h uint64) {
	group := pos / typedGroupWords
	c := t.ctrl(group)
	c.Store(c.Load() &^ (typedCtrlByteMask << typedCtrlByteShift(pos)))
	t.stepOverflow(h, group, typedOverflowDown)
}

func (t typedTable) prefetchAhead(group uint64) {
	if ahead := group + typedPrefetchGroups; ahead <= t.mask {
		prefetchGroupSlots(unsafe.Pointer(t.ctrl(ahead)))
	}
}

func (t typedTable) prefetchRun(group uint64, groups int) {
	if group <= t.mask {
		prefetchGroupRun(unsafe.Pointer(t.ctrl(group)), uintptr(min(uint64(groups), t.mask+1-group)))
	}
}

func (t typedTable) placeFresh(p unsafe.Pointer, h uint64) {
	for group := h >> t.shift; ; group = (group + 1) & t.mask {
		word := (*uint64)(unsafe.Pointer(t.ctrl(group)))
		if empty := typedZeroBytes(*word); empty != 0 {
			pos := typedSlotPos(group, empty)
			*t.slot(pos) = p
			*word |= typedFingerprint(h) << typedCtrlByteShift(pos)
			return
		}
		if *word < typedOverflowMax {
			*word += typedOverflowUp
		}
	}
}

func (e *typedEntry[K]) ptrCell() *unsafe.Pointer {
	return (*unsafe.Pointer)(unsafe.Pointer(&e.val))
}

func (e *typedEntry[K]) hashCell() *uint64 {
	return (*uint64)(unsafe.Add(unsafe.Pointer(e), unsafe.Sizeof(*e)))
}

func (e *typedEntry[K]) metaCell() *atomic.Pointer[typedMeta] {
	return (*atomic.Pointer[typedMeta])(unsafe.Add(unsafe.Pointer(e), unsafe.Sizeof(*e)+typedWordBytes))
}

func typedSealPointer() unsafe.Pointer {
	return unsafe.Pointer(&typedSentinels[0])
}

func typedMetaPointer() unsafe.Pointer {
	return unsafe.Pointer(&typedSentinels[1])
}

func typedBuriedPointer() unsafe.Pointer {
	return unsafe.Pointer(&typedSentinels[2])
}

func typedReservedPointer(p unsafe.Pointer) bool {
	return uintptr(p)-uintptr(unsafe.Pointer(&typedSentinels)) < typedSentinelCount
}

func typedReservedBits(b uint64) bool {
	return b-typedSealBits < typedReservedCount
}

const (
	keyKindOther uint8 = iota
	keyKindString
	keyKindInt64
)

func detectKeyKind[K comparable]() uint8 {
	var z K
	switch any(z).(type) {
	case string:
		return keyKindString
	case int, int64, uint, uint64, uintptr:
		if unsafe.Sizeof(z) == 8 {
			return keyKindInt64
		}
	}
	return keyKindOther
}

func toBits[V any](v V) uint64 {
	var b uint64
	*(*V)(unsafe.Pointer(&b)) = v
	return b
}

func fromBits[V any](b uint64) V {
	return *(*V)(unsafe.Pointer(&b))
}

func toPointerWord[V any](v V) unsafe.Pointer {
	return *(*unsafe.Pointer)(unsafe.Pointer(&v))
}

func fromPointerWord[V any](p unsafe.Pointer) V {
	return *(*V)(unsafe.Pointer(&p))
}

// valueHasPointer reports whether V contains a pointer the garbage collector
// must track. A V that contains a pointer and fits in a machine word is itself a
// single pointer, so such values are stored in a GC-scanned pointer field rather
// than the unscanned bits word (otherwise GC would reclaim the pointee).
func valueHasPointer[V any]() bool {
	return typeHasPointer(reflect.TypeFor[V]())
}

func typeHasPointer(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.Chan, reflect.Map,
		reflect.Func, reflect.Slice, reflect.String, reflect.Interface:
		return true
	case reflect.Array:
		return t.Len() > 0 && typeHasPointer(t.Elem())
	case reflect.Struct:
		for i := 0; i < t.NumField(); i++ {
			if typeHasPointer(t.Field(i).Type) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func (m *TypedMap[K, V]) isReservedLiteral(val V) bool {
	return !m.isWide() && !m.valPtr && typedReservedBits(toBits(val))
}

func (m *TypedMap[K, V]) needsEntry(val V, md *typedMeta) bool {
	return md != nil || m.isReservedLiteral(val)
}

func (m *TypedMap[K, V]) sameValue(left, right V) bool {
	if m.isWide() || !m.bitwiseEqual {
		return m.valuesEqual(left, right)
	}
	if m.valPtr {
		return toPointerWord(left) == toPointerWord(right)
	}
	return toBits(left) == toBits(right)
}

func (m *TypedMap[K, V]) isMeta(e *typedEntry[K]) bool {
	if m.valPtr {
		return atomic.LoadPointer(e.ptrCell()) == typedMetaPointer()
	}
	return e.val.Load() == typedMetaBits
}

func (m *TypedMap[K, V]) entryHash(e *typedEntry[K]) uint64 {
	switch {
	case !m.bare:
		return *e.hashCell()
	case unsafe.Sizeof(e.key) == unsafe.Sizeof(int64(0)) && m.keyKind == keyKindInt64:
		return hashInt64(m.seed64, *(*int64)(unsafe.Pointer(&e.key)))
	default:
		return m.hash(e.key)
	}
}

func (m *TypedMap[K, V]) metaValue(md *typedMeta) V {
	if m.isWide() {
		return *(*V)(md.ptr)
	}
	if m.valPtr {
		return fromPointerWord[V](md.ptr)
	}
	return fromBits[V](md.bits)
}

func (m *TypedMap[K, V]) loadCell(e *typedEntry[K]) (V, bool) {
	if m.valPtr {
		p := atomic.LoadPointer(e.ptrCell())
		return fromPointerWord[V](p), !typedReservedPointer(p)
	}
	b := e.val.Load()
	return fromBits[V](b), !typedReservedBits(b)
}

func (m *TypedMap[K, V]) initCell(e *typedEntry[K], val V) {
	if m.valPtr {
		*e.ptrCell() = toPointerWord(val)
		return
	}
	*(*uint64)(unsafe.Pointer(&e.val)) = toBits(val)
}

func (m *TypedMap[K, V]) initMetaCell(e *typedEntry[K]) {
	if m.valPtr {
		*e.ptrCell() = typedMetaPointer()
		return
	}
	*(*uint64)(unsafe.Pointer(&e.val)) = typedMetaBits
}

func (m *TypedMap[K, V]) swapCell(e *typedEntry[K], val V) V {
	if m.isIface() {
		return m.ifaceSwapCell(e, val)
	}
	if m.isWide() {
		prev, _ := m.wideSwap(e, val, false)
		return prev
	}
	if m.valPtr {
		return fromPointerWord[V](atomic.SwapPointer(e.ptrCell(), toPointerWord(val)))
	}
	return fromBits[V](e.val.Swap(toBits(val)))
}

func (m *TypedMap[K, V]) casCell(e *typedEntry[K], old, new V) bool {
	if m.isIface() {
		return m.replaceMatchingPointer(e, old, ifaceData(new))
	}
	if m.isWide() {
		return m.wideCompareAndSwap(e, old, new)
	}
	if m.valPtr {
		if !m.bitwiseEqual {
			return m.replaceMatchingPointer(e, old, toPointerWord(new))
		}
		return atomic.CompareAndSwapPointer(e.ptrCell(), toPointerWord(old), toPointerWord(new))
	}
	if !m.bitwiseEqual {
		return m.replaceMatching(e, old, toBits(new))
	}
	return e.val.CompareAndSwap(toBits(old), toBits(new))
}

func (m *TypedMap[K, V]) sealCell(e *typedEntry[K]) V {
	if m.isIface() {
		return m.ifaceSealCell(e)
	}
	if m.isWide() {
		var prev V
		m.wideSeal(e, &prev)
		return prev
	}
	if m.valPtr {
		return fromPointerWord[V](atomic.SwapPointer(e.ptrCell(), typedSealPointer()))
	}
	return fromBits[V](e.val.Swap(typedSealBits))
}

func (m *TypedMap[K, V]) sealCellIf(e *typedEntry[K], old V) bool {
	if m.isIface() {
		return m.replaceMatchingPointer(e, old, typedSealPointer())
	}
	if m.isWide() {
		return m.wideSealIf(e, old)
	}
	if m.valPtr {
		if !m.bitwiseEqual {
			return m.replaceMatchingPointer(e, old, typedSealPointer())
		}
		return atomic.CompareAndSwapPointer(e.ptrCell(), toPointerWord(old), typedSealPointer())
	}
	if !m.bitwiseEqual {
		return m.replaceMatching(e, old, typedSealBits)
	}
	return e.val.CompareAndSwap(toBits(old), typedSealBits)
}

func (m *TypedMap[K, V]) tryFastSwap(e *typedEntry[K], val V, timed bool) (V, bool) {
	if m.isWide() {
		return m.wideSwap(e, val, timed)
	}
	if m.isReservedLiteral(val) {
		var zero V
		return zero, false
	}
	for {
		old, live := m.loadCell(e)
		if !live || (timed && !m.permanent(e)) {
			return old, false
		}
		if m.casWord(e, old, val) {
			m.touch(e)
			return old, true
		}
	}
}

func (m *TypedMap[K, V]) storeCell(e *typedEntry[K], val V) {
	if m.isIface() {
		atomic.StorePointer(e.ptrCell(), ifaceData(val))
		return
	}
	if m.isWide() {
		m.wideUnseal(e, val)
		return
	}
	if m.valPtr {
		atomic.StorePointer(e.ptrCell(), toPointerWord(val))
		return
	}
	e.val.Store(toBits(val))
}

func typedClock() int64 {
	return turbo.Now()
}

func typedTimedLayout[K comparable](bare, valPtr bool) (uintptr, uintptr) {
	switch {
	case bare && valPtr:
		return unsafe.Offsetof(typedPtrTimedEntry[K]{}.deadline), unsafe.Sizeof(typedPtrTimedEntry[K]{})
	case bare:
		return unsafe.Offsetof(typedTimedEntry[K]{}.deadline), unsafe.Sizeof(typedTimedEntry[K]{})
	case valPtr:
		return unsafe.Offsetof(typedPtrHashedTimedEntry[K]{}.deadline), unsafe.Sizeof(typedPtrHashedTimedEntry[K]{})
	default:
		return unsafe.Offsetof(typedHashedTimedEntry[K]{}.deadline), unsafe.Sizeof(typedHashedTimedEntry[K]{})
	}
}

func deadlineRetired(deadline int64) bool {
	return deadline <= typedDeletedDeadline
}

func claimDeadline(cell *atomic.Int64, deadline int64) bool {
	return deadlineRetired(deadline) || cell.CompareAndSwap(deadline, typedExpiredDeadline)
}

func claimLapsed(cell *atomic.Int64, now int64) bool {
	deadline := cell.Load()
	if !typedExpired(deadline, now) {
		return false
	}
	return claimDeadline(cell, deadline) || deadlineRetired(cell.Load())
}

func (m *TypedMap[K, V]) deadlineCell(e *typedEntry[K]) *atomic.Int64 {
	return (*atomic.Int64)(unsafe.Add(unsafe.Pointer(e), m.timedOff))
}

func (m *TypedMap[K, V]) deadlineOf(e *typedEntry[K]) int64 {
	if e == nil || !m.plainLive(e) {
		return typedNowUnread
	}
	return m.deadlineCell(e).Load()
}

func (m *TypedMap[K, V]) holdsBits(e *typedEntry[K], val V) bool {
	if m.valPtr {
		return atomic.LoadPointer(e.ptrCell()) == toPointerWord(val)
	}
	b := e.val.Load()
	return b == toBits(val) && !typedReservedBits(b)
}

func (m *TypedMap[K, V]) refreshInPlace(e *typedEntry[K], cur, deadline, now int64) bool {
	if cur == typedNever || deadline < cur || typedExpired(cur, now) {
		return false
	}
	if !m.deadlineCell(e).CompareAndSwap(cur, deadline) {
		return false
	}
	m.touch(e)
	return true
}

func (m *TypedMap[K, V]) plainLive(e *typedEntry[K]) bool {
	if m.isIface() {
		return m.ifaceLive(e)
	}
	if m.isWide() {
		return wideLive(e.val.Load())
	}
	_, live := m.loadCell(e)
	return live
}

func (m *TypedMap[K, V]) permanent(e *typedEntry[K]) bool {
	return m.deadlineCell(e).Load() == typedNever
}

func (m *TypedMap[K, V]) expired(e *typedEntry[K], now int64) bool {
	return claimLapsed(m.deadlineCell(e), now)
}

func (m *TypedMap[K, V]) readExpiring(e *typedEntry[K], v V) (V, bool) {
	if m.expired(e, m.now()) {
		var zero V
		return zero, false
	}
	return v, true
}

func (m *TypedMap[K, V]) pastDeadline(e *typedEntry[K], timed bool, now int64) bool {
	return timed && typedExpired(m.deadlineCell(e).Load(), now)
}

func (m *TypedMap[K, V]) readEntry(e *typedEntry[K], now int64, consume bool) (V, uint8) {
	timed := m.timed.Load()
	if timed && now == typedNowUnread {
		now = m.now()
	}
	if m.isIface() {
		if v, state, settled := m.ifaceReadCell(e, timed, now); settled {
			return v, state
		}
	} else if m.isWide() {
		v, state := m.wideRead(e)
		if wideLive(state) {
			if m.pastDeadline(e, timed, now) && m.expired(e, now) {
				return v, typedStateDead
			}
			return v, typedStateLive
		}
		if state != typedMetaBits {
			return v, typedStateSealed
		}
	} else if m.valPtr {
		p := atomic.LoadPointer(e.ptrCell())
		if p == typedSealPointer() {
			return fromPointerWord[V](nil), typedStateSealed
		}
		if p == typedBuriedPointer() {
			return fromPointerWord[V](nil), typedStateDead
		}
		if p != typedMetaPointer() {
			if m.pastDeadline(e, timed, now) && m.expired(e, now) {
				return fromPointerWord[V](p), typedStateDead
			}
			return fromPointerWord[V](p), typedStateLive
		}
	} else {
		b := e.val.Load()
		if b != typedMetaBits {
			if typedReservedBits(b) {
				return fromBits[V](0), typedStateSealed
			}
			if m.pastDeadline(e, timed, now) && m.expired(e, now) {
				return fromBits[V](b), typedStateDead
			}
			return fromBits[V](b), typedStateLive
		}
	}
	md := e.metaCell().Load()
	v := m.metaValue(md)
	if md.expiring {
		if now == typedNowUnread {
			now = m.now()
		}
		if md.lapsed(now) {
			return v, typedStateDead
		}
	}
	if md.hitLimited {
		var left int64
		if consume {
			if left = md.hits.Add(-1); left == 0 {
				m.noteSpent(e)
			}
		} else {
			left = md.hits.Load() - 1
		}
		switch {
		case left < typedHitsClaimed:
			return v, typedStateSealed
		case left < 0:
			return v, typedStateDead
		}
	}
	return v, typedStateLive
}

func (m *TypedMap[K, V]) peekEntry(e *typedEntry[K]) (V, uint8) {
	if !m.timed.Load() {
		switch {
		case m.isWide() && m.wideBoxed():
			if box := m.liveBox(e); box != nil {
				return *(*V)(box), typedStateLive
			}
		case m.isIface():
			if v, live := m.ifaceLoad(e); live {
				return v, typedStateLive
			}
		case m.isWide():
			var v V
			if wideLive(m.wideReadInto(e, &v)) {
				return v, typedStateLive
			}
		default:
			if v, live := m.loadCell(e); live {
				return v, typedStateLive
			}
		}
	}
	return m.readEntry(e, typedNowUnread, false)
}

// NewTyped returns an empty TypedMap with a default capacity and an automatically
// chosen shard count.
//
// Example, a string-keyed map of int64 counters:
//
//	m := alosmap.NewTyped[string, int64]()
//	m.Store("hits", 1)
//
// Example, a struct value stored inline (any V works, including strings and
// structs holding pointers):
//
//	m := alosmap.NewTyped[int64, Session]()
//	m.Store(42, Session{ID: 7, Name: "ana"})
func NewTyped[K comparable, V any](opts ...Option) *TypedMap[K, V] {
	cfg := defaultConfig()
	cfg.capacity = 64
	for _, o := range opts {
		o(&cfg)
	}
	return newTypedWithOptions[K, V](cfg)
}

const (
	typedClonerNeedsInterface = "alosmap: WithValueCloner needs an interface value type such as any; a TypedMap with a concrete value type stores copies and cannot use a cloner"
	typedClonerWrongType      = "alosmap: the value cloner returned a value that is not of the map's value type"
)

func newTypedWithOptions[K comparable, V any](cfg config) *TypedMap[K, V] {
	settled := cfg
	settled.normalize()
	if settled.hasCustomCloner && reflect.TypeFor[V]().Kind() != reflect.Interface {
		panic(typedClonerNeedsInterface)
	}
	m := newTypedFromConfig[K, V](cfg)
	if settled.hasCustomCloner {
		m.iface.cloneValue = settled.cloneValue
	}
	if settled.prealloc > 0 {
		m.Prealloc(settled.prealloc)
	}
	return m
}

// NewTypedSized returns an empty TypedMap pre-sized for capacity entries spread
// across shardCount shards.
//
// capacity is the expected number of live entries; it sizes the initial tables so
// the map avoids early growth. Example: NewTypedSized[string, int64](100_000, 0)
// pre-sizes for 100k entries.
//
// shardCount is the number of independent write shards. Pass 0 (or any value below
// 1) to let the map choose a count from capacity and GOMAXPROCS; positive values
// are rounded up to the next power of two. Example: NewTypedSized[string, int64](10_000, 16)
// forces 16 shards, while NewTypedSized[string, int64](10_000, 0) auto-selects.
//
// V may be any type; see TypedMap for how each kind of value is stored.
func NewTypedSized[K comparable, V any](capacity, shardCount int, opts ...Option) *TypedMap[K, V] {
	cfg := defaultConfig()
	for _, o := range opts {
		o(&cfg)
	}
	cfg.capacity = capacity
	cfg.shardCount = shardCount
	return newTypedWithOptions[K, V](cfg)
}

func newTypedFromConfig[K comparable, V any](cfg config) *TypedMap[K, V] {
	autoShards := cfg.shardCount <= 0
	cfg.normalize()
	shardCount := cfg.shardCount
	if autoShards {
		shardCount = typedBoundedShards(min(maxAutoShards, shardCount*typedShardBoost), cfg.maxSize)
	}
	seed64 := avalanche(uint64(time.Now().UnixNano()) ^ (uint64(shardCount) << 32) ^ hashSeed2)
	if seed64 == 0 {
		seed64 = hashSeed1
	}
	keyKind := detectKeyKind[K]()
	bare := keyKind != keyKindOther
	iface := reflect.TypeFor[V]().Kind() == reflect.Interface
	wide := isWideValue[V]()
	valPtr := valueHasPointer[V]() && (!wide || iface)
	flat := keyKind == keyKindInt64 && !valPtr && !wide && cfg.maxSize <= 0
	groupLoad := typedPresizeGroupLoad
	if flat {
		groupLoad = typedFlatPresizeLoad
	}
	perShard := nextPowerOfTwo(maxInt(typedMinGroups, (cfg.capacity/shardCount+groupLoad-1)/groupLoad))
	entryBytes := unsafe.Sizeof(typedHashedEntry[K]{})
	if bare {
		entryBytes = unsafe.Sizeof(typedEntry[K]{})
	}
	m := &TypedMap[K, V]{
		seed:            maphash.MakeSeed(),
		seed64:          seed64,
		keyKind:         keyKind,
		bare:            bare,
		valPtr:          valPtr,
		flat:            flat,
		wide:            wide,
		incomparable:    !reflect.TypeFor[V]().Comparable(),
		interfaceValue:  iface,
		bitwiseEqual:    !wide && bitwiseComparable(reflect.TypeFor[V]()),
		padPlain:        !bare && !wide && entryBytes%typedPadAlign == typedPadBytes,
		plainStride:     entryBytes,
		shardMask:       uint64(shardCount - 1),
		handles:         make([]unsafe.Pointer, shardCount),
		shards:          make([]typedShard, shardCount),
		cleanupInterval: cfg.cleanupInterval,
		groupLoad:       typedGroupLoadFor(cfg.loadFactor),
	}
	if m.padPlain {
		m.plainStride += typedPadBytes
	}
	switch {
	case iface:
		m.plainStride, m.ifaceTypeOff, m.timedOff, m.timedStride = typedIfaceLayout[K](bare)
	case wide:
		m.wideLayout, m.plainStride, m.timedOff, m.timedStride = newTypedWideLayout[K, V](bare)
	default:
		m.timedOff, m.timedStride = typedTimedLayout[K](bare, valPtr)
	}
	m.initBound(cfg)
	for i := range m.handles {
		m.shards[i].minDeadline.Store(typedNever)
		if m.flat {
			m.handles[i] = newFlatTable(perShard)
		} else {
			m.handles[i] = newTypedTable(perShard)
		}
		m.shards[i].floor = perShard
		m.shards[i].depth = typedDefaultChunk
		m.shards[i].firstChunk = typedDefaultChunk
	}
	m.tables = unsafe.Pointer(unsafe.SliceData(m.handles))
	m.entryTables = m.tables
	if m.flat {
		m.entryHandles = make([]unsafe.Pointer, shardCount)
		m.entryTables = unsafe.Pointer(unsafe.SliceData(m.entryHandles))
	}
	if m.cleanupInterval > 0 {
		m.janitor = &typedJanitor{stop: make(chan struct{}), done: make(chan struct{})}
	}
	return m
}

func (j *typedJanitor) halt() {
	j.once.Do(func() { close(j.stop) })
}

func (m *TypedMap[K, V]) maybeStartCleaner() {
	if m.janitor == nil || m.cleanerStarted.Load() {
		return
	}
	if m.cleanerStarted.CompareAndSwap(false, true) {
		runtime.AddCleanup(m, (*typedJanitor).halt, m.janitor)
		go typedCleanupLoop(weak.Make(m), m.cleanupInterval, m.janitor)
	}
}

func typedCleanupLoop[K comparable, V any](ref weak.Pointer[TypedMap[K, V]], interval time.Duration, j *typedJanitor) {
	defer close(j.done)
	ticker := turbo.NewTicker(interval)
	defer ticker.Stop()
	pace := newCleanerPace(interval)
	skipped := int64(0)
	for {
		select {
		case <-ticker.C:
			if pace.skip() {
				skipped++
				continue
			}
			m := ref.Value()
			if m == nil {
				return
			}
			m.cleanupSkips.Add(skipped)
			m.cleanupRuns.Add(1)
			skipped = 0
			pace.record(m.cleanupPass())
		case <-j.stop:
			return
		}
	}
}

func (m *TypedMap[K, V]) ensureTimed() {
	if !m.timed.Load() {
		m.convertTimed()
	}
}

func (m *TypedMap[K, V]) convertTimed() {
	m.timedMu.Lock()
	defer m.timedMu.Unlock()
	if m.timed.Load() {
		return
	}
	for i := range m.shards {
		s := &m.shards[i]
		if !s.mu.TryLock() {
			s.lockContended()
		}
		m.retimeLocked(s, uint64(i))
		s.mu.Unlock()
	}
	m.timed.Store(true)
}

func (m *TypedMap[K, V]) retimeLocked(s *typedShard, shardIndex uint64) {
	s.timed = true
	s.dropSlab()
	old := m.tableAt(shardIndex)
	if old.flat() {
		m.promoteLocked(s, shardIndex, old)
		return
	}
	if s.count.Load() == 0 {
		return
	}
	handle := newTypedTable(old.groups())
	nt := decodeTypedTable(handle)
	s.epoch.Add(1)
	var kept int64
	for group := uint64(0); group <= old.mask; group++ {
		for full := old.ctrl(group).Load() & typedCtrlHigh; full != 0; full &= full - 1 {
			e := (*typedEntry[K])(atomic.LoadPointer(old.slot(typedSlotPos(group, full))))
			h := m.entryHash(e)
			if !m.isMeta(e) {
				val := m.sealCell(e)
				e = m.carryStamp(e, m.newEntry(s, h, e.key, &val, nil, typedNever))
			}
			nt.placeFresh(unsafe.Pointer(e), h)
			kept++
		}
	}
	s.count.Store(kept)
	atomic.StorePointer(m.entryCell(shardIndex), handle)
	s.epoch.Add(1)
	s.noteResize()
}

// Prealloc sets how many entry nodes each shard allocates per batch and returns
// the map for chaining. Each shard allocates entries in batches and hands them out as keys
// are inserted. A shard's first batch covers its share of the initial capacity,
// and later batches grow with the shard up to chunk entries.
// Call it once after construction, before concurrent use.
//
// Example, batch 256 entries at a time:
//
//	m := alosmap.NewTyped[string, int64]().Prealloc(256)
//
// Example, a larger batch for an insert-heavy, long-lived map:
//
//	m := alosmap.NewTypedSized[string, int64](1_000_000, 0).Prealloc(1024)
//
// A chunk below 1 is treated as 1.
func (m *TypedMap[K, V]) Prealloc(chunk int) *TypedMap[K, V] {
	if chunk < 1 {
		chunk = 1
	}
	for i := range m.shards {
		s := &m.shards[i]
		s.depth = int32(min(chunk, math.MaxInt32))
		s.firstChunk = int32(min(max(minSlabNodes, m.tableAt(uint64(i)).groups()*typedPresizeGroupLoad), math.MaxInt32))
	}
	return m
}

func (m *TypedMap[K, V]) allocPlain(count int) *typedEntry[K] {
	switch {
	case m.bounded:
		return (*typedEntry[K])(m.allocStampedTimed(count))
	case m.isIface():
		return (*typedEntry[K])(m.ifaceAlloc(count))
	case m.wide:
		return m.allocWidePlain(count)
	case m.bare && m.valPtr:
		return (*typedEntry[K])(unsafe.Pointer(unsafe.SliceData(make([]typedPtrEntry[K], count))))
	case m.bare:
		return unsafe.SliceData(make([]typedEntry[K], count))
	case m.valPtr && m.padPlain:
		return (*typedEntry[K])(unsafe.Pointer(unsafe.SliceData(make([]typedPtrPadEntry[K], count))))
	case m.valPtr:
		return (*typedEntry[K])(unsafe.Pointer(unsafe.SliceData(make([]typedPtrHashedEntry[K], count))))
	case m.padPlain:
		return (*typedEntry[K])(unsafe.Pointer(unsafe.SliceData(make([]typedPadEntry[K], count))))
	default:
		return (*typedEntry[K])(unsafe.Pointer(unsafe.SliceData(make([]typedHashedEntry[K], count))))
	}
}

func (m *TypedMap[K, V]) allocTimed(count int) unsafe.Pointer {
	switch {
	case m.bounded:
		return m.allocStampedTimed(count)
	case m.isIface():
		return m.ifaceAllocTimed(count)
	case m.wide:
		return m.allocWideTimed(count)
	case m.bare && m.valPtr:
		return unsafe.Pointer(unsafe.SliceData(make([]typedPtrTimedEntry[K], count)))
	case m.bare:
		return unsafe.Pointer(unsafe.SliceData(make([]typedTimedEntry[K], count)))
	case m.valPtr:
		return unsafe.Pointer(unsafe.SliceData(make([]typedPtrHashedTimedEntry[K], count)))
	default:
		return unsafe.Pointer(unsafe.SliceData(make([]typedHashedTimedEntry[K], count)))
	}
}

func (m *TypedMap[K, V]) allocMeta() *typedEntry[K] {
	if m.bounded {
		return m.allocStampedMeta()
	}
	if m.valPtr {
		return (*typedEntry[K])(unsafe.Pointer(new(typedPtrMetaEntry[K])))
	}
	return (*typedEntry[K])(unsafe.Pointer(new(typedMetaEntry[K])))
}

func (m *TypedMap[K, V]) newPlain(s *typedShard) *typedEntry[K] {
	stride := m.plainStride
	if s.timed {
		stride = m.timedStride
	}
	if s.off >= s.chunkLen {
		size := int(min(s.depth, s.firstChunk))
		if s.chunked > 0 {
			size = min(int(s.depth), max(minSlabNodes, s.chunked/2))
		}
		if s.timed {
			s.chunk = m.allocTimed(size)
		} else {
			s.chunk = unsafe.Pointer(m.allocPlain(size))
		}
		s.chunkLen = int32(size)
		s.chunked += size
		s.off = 0
	}
	e := (*typedEntry[K])(unsafe.Add(s.chunk, uintptr(s.off)*stride))
	s.off++
	return e
}

func (s *typedShard) dropSlab() {
	s.chunk, s.chunkLen, s.off, s.chunked, s.spare = nil, 0, 0, 0, nil
}

func (m *TypedMap[K, V]) metaFor(val *V, md *typedMeta, deadline int64) *typedMeta {
	if m.isIface() && m.iface.cloneValue != nil && (md == nil || !md.precloned) {
		md = m.clonedMeta(val, md, deadline)
	}
	if md == nil {
		if !m.isReservedLiteral(*val) {
			return nil
		}
		md = &typedMeta{expiring: deadline != typedNever}
		md.expireAt.Store(deadline)
	}
	switch {
	case m.isWide():
		md.ptr = m.metaBox(md, val)
	case m.valPtr:
		md.ptr = toPointerWord(*val)
	default:
		md.bits = toBits(*val)
	}
	return md
}

func (m *TypedMap[K, V]) newEntry(s *typedShard, h uint64, key K, val *V, md *typedMeta, deadline int64) *typedEntry[K] {
	if md == nil {
		e := m.newPlain(s)
		if !m.bare {
			*e.hashCell() = h
		}
		if m.isIface() {
			m.ifaceInit(e, key, val)
		} else {
			e.key = key
			if m.isWide() {
				m.initWideCell(e, val)
			} else {
				m.initCell(e, *val)
			}
		}
		if s.timed {
			*(*int64)(unsafe.Pointer(m.deadlineCell(e))) = deadline
			lowerMinDeadline(&s.minDeadline, deadline)
		}
		m.touch(e)
		return e
	}
	e := m.allocMeta()
	*e.hashCell() = h
	m.installMeta(s, e, md)
	if m.isIface() {
		key = m.heapKey(key)
	}
	e.key = key
	m.initMetaCell(e)
	m.touch(e)
	return e
}

func (m *TypedMap[K, V]) installMeta(s *typedShard, e *typedEntry[K], md *typedMeta) {
	s.meta = true
	if md.expiring {
		lowerMinDeadline(&s.minDeadline, md.expireAt.Load())
	}
	if m.isIface() {
		m.retrackMeta(s, e, md)
	}
	e.metaCell().Store(md)
}

func (m *TypedMap[K, V]) handleCell(shardIndex uint64) *unsafe.Pointer {
	return (*unsafe.Pointer)(unsafe.Add(m.tables, uintptr(shardIndex)*typedHandleBytes))
}

func (m *TypedMap[K, V]) tableAt(shardIndex uint64) typedTable {
	handle := atomic.LoadPointer(m.entryCell(shardIndex))
	inline := handle == nil
	if inline {
		handle = atomic.LoadPointer(m.handleCell(shardIndex))
	}
	shift := uintptr(handle) & typedHandleMask
	return typedTable{base: unsafe.Add(handle, -int(shift)), mask: ^uint64(0) >> shift, shift: uint(shift), inline: inline}
}

func (m *TypedMap[K, V]) hash(key K) uint64 {
	switch m.keyKind {
	case keyKindInt64:
		return hashInt64(m.seed64, *(*int64)(unsafe.Pointer(&key)))
	case keyKindString:
		return hashString(m.seed64, *(*string)(unsafe.Pointer(&key)))
	default:
		return maphash.Comparable(m.seed, key)
	}
}

func (m *TypedMap[K, V]) seek(key K) (*typedEntry[K], uint64, *unsafe.Pointer) {
	var h uint64
	switch {
	case unsafe.Sizeof(key) == unsafe.Sizeof(int64(0)) && m.flat:
		h = hashInt64(m.seed64, *(*int64)(unsafe.Pointer(&key)))
		if handle := atomic.LoadPointer(m.handleCell(h & m.shardMask)); handle != typedPromoted {
			shift := uintptr(handle) & typedHandleMask
			base := unsafe.Add(handle, -int(shift))
			group := int(h >> shift)
			ctrl := atomic.LoadUint64((*uint64)(unsafe.Add(base, group*typedWordBytes)))
			match := typedZeroLanes(ctrl ^ typedFlatTag(h)*typedLaneOnes)
			if match == 0 {
				if typedZeroLanes(ctrl) != 0 {
					return nil, h, nil
				}
				return m.seekCold(key)
			}
			line := unsafe.Add(base, ^group*typedFlatLineBytes)
			touchLine(line)
			e := (*typedEntry[K])(unsafe.Add(line, bits.TrailingZeros64(match)-typedLaneTop))
			if e.key != key {
				return m.seekCold(key)
			}
			return e, h, nil
		}
	case unsafe.Sizeof(key) == unsafe.Sizeof(int64(0)) && m.keyKind == keyKindInt64:
		h = hashInt64(m.seed64, *(*int64)(unsafe.Pointer(&key)))
	case unsafe.Sizeof(key) == unsafe.Sizeof("") && m.keyKind == keyKindString:
		text := *(*string)(unsafe.Pointer(&key))
		if length := len(text); uint(length-hashMidStringMin) <= hashMidStringMax-hashMidStringMin {
			h = hashMidString(m.seed64, unsafe.Pointer(unsafe.StringData(text)), length)
		} else if uint(length-hashShortStringMin) < hashMidStringMin-hashShortStringMin {
			h = hashShortString(m.seed64, unsafe.Pointer(unsafe.StringData(text)), length)
		} else if uint(length-hashTinyStringMin) < hashShortStringMin-hashTinyStringMin {
			h = hashTinyString(m.seed64, unsafe.Pointer(unsafe.StringData(text)), length)
		} else {
			h = hashString(m.seed64, text)
		}
	default:
		return m.seekCold(key)
	}
	handle := atomic.LoadPointer(m.entryCell(h & m.shardMask))
	shift := uintptr(handle) & typedHandleMask
	g := unsafe.Add(unsafe.Add(handle, -int(shift)), int(h>>shift)*typedGroupBytes)
	slots := unsafe.Add(g, typedSlotBias)
	ctrl := atomic.LoadUint64((*uint64)(g))
	match := typedZeroBytes(ctrl ^ typedFingerprint(h)*typedCtrlOnes)
	if match == 0 {
		if ctrl>>typedOverflowShift == 0 {
			return nil, h, nil
		}
		return m.seekCold(key)
	}
	slot := (*unsafe.Pointer)(unsafe.Add(slots, bits.TrailingZeros64(match)))
	e := (*typedEntry[K])(atomic.LoadPointer(slot))
	if e != nil && e.key == key {
		return e, h, slot
	}
	return m.seekCold(key)
}

func (m *TypedMap[K, V]) seekCold(key K) (*typedEntry[K], uint64, *unsafe.Pointer) {
	h := m.hash(key)
	if m.flat {
		if handle := atomic.LoadPointer(m.handleCell(h & m.shardMask)); handle != typedPromoted {
			return m.flatProbe(handle, h, key), h, nil
		}
	}
	return m.probe(atomic.LoadPointer(m.entryCell(h&m.shardMask)), h, key), h, nil
}

func (m *TypedMap[K, V]) probe(handle unsafe.Pointer, h uint64, key K) *typedEntry[K] {
	shift := uintptr(handle) & typedHandleMask
	want := typedFingerprint(h) * typedCtrlOnes
	home := h >> shift
	for group := home; ; {
		g := unsafe.Add(handle, int(group)*typedGroupBytes-int(shift))
		ctrl := atomic.LoadUint64((*uint64)(g))
		for match := typedZeroBytes(ctrl ^ want); match != 0; match &= match - 1 {
			e := (*typedEntry[K])(atomic.LoadPointer((*unsafe.Pointer)(unsafe.Add(g, bits.TrailingZeros64(match)+typedSlotBias))))
			if e != nil && e.key == key {
				return e
			}
		}
		if ctrl>>typedOverflowShift == 0 {
			return nil
		}
		if group = (group + 1) & (^uint64(0) >> shift); group == home {
			return nil
		}
	}
}

func (m *TypedMap[K, V]) locate(t typedTable, h uint64, key K) (*typedEntry[K], uint64) {
	if t.flat() {
		return m.flatLocate(t, h, key)
	}
	want := typedFingerprint(h) * typedCtrlOnes
	var free uint64
	absent := false
	home := h >> t.shift
	for group := home; ; {
		ctrl := t.ctrl(group).Load()
		for match := typedZeroBytes(ctrl ^ want); match != 0; match &= match - 1 {
			pos := typedSlotPos(group, match)
			if e := (*typedEntry[K])(atomic.LoadPointer(t.slot(pos))); e != nil && e.key == key {
				return e, pos
			}
		}
		if free == 0 {
			if empty := typedZeroBytes(ctrl); empty != 0 {
				free = typedSlotPos(group, empty)
			}
		}
		group = (group + 1) & t.mask
		absent = absent || ctrl>>typedOverflowShift == 0 || group == home
		if absent && free != 0 {
			return nil, free
		}
	}
}

func (s *typedShard) unsettled() bool {
	return s.epoch.Load()&1 != 0
}

func (s *typedShard) lockContended() {
	for spin := 1; spin <= typedLockSpins; spin++ {
		spinPause()
		if s.mu.TryLock() {
			s.noteSpins(spin)
			return
		}
	}
	busy := 0
	for ; busy < typedBusySpins && s.unsettled(); busy++ {
		spinPause()
	}
	s.mu.Lock()
	s.noteSpins(typedLockSpins + busy)
}

func (s *typedShard) noteSpins(spins int) {
	if s.stats != nil {
		s.stats.writerSpins.Add(int64(spins))
	}
}

func (s *typedShard) noteResize() {
	if s.stats != nil {
		s.stats.resizes.Add(1)
	}
}

func (s *typedShard) noteReclaimed(expired, spent int64) {
	if s.stats != nil {
		s.stats.expiredDeletes.Add(expired)
		s.stats.hitDeletes.Add(spent)
	}
}

func targetTypedGroups(curGroups, live, groupLoad, growth int) int {
	required := nextPowerOfTwo(maxInt(typedMinGroups, (live+groupLoad-1)/groupLoad))
	if required > curGroups {
		return maxInt(curGroups*growth, required)
	}
	return required
}

func (s *typedShard) wantGroups(t typedTable) int {
	live, groupLoad := s.live(t), s.groupLoad(t)
	if groupLoad == typedChurnLoad {
		return max(s.floor, nextPowerOfTwo(max(typedMinGroups, live)))
	}
	growth := typedGrowthFactor
	if t.flat() && t.groups() >= typedFlatSteadyGroups {
		growth = typedFlatSteadyGrowth
	}
	return max(s.floor, targetTypedGroups(t.groups(), live, groupLoad, growth))
}

func (m *TypedMap[K, V]) rebuildLocked(s *typedShard, shardIndex uint64, old typedTable, handle unsafe.Pointer) typedTable {
	return m.rebuildDroppingLocked(s, shardIndex, old, handle, s.buried > 0)
}

func (m *TypedMap[K, V]) rebuildDroppingLocked(s *typedShard, shardIndex uint64, old typedTable, handle unsafe.Pointer, dropRetired bool) typedTable {
	if handle == nil {
		handle = newTable(s.wantGroups(old), old.flat())
	}
	s.noteResize()
	if old.flat() {
		return m.flatRebuildLocked(s, shardIndex, old, handle)
	}
	nt := decodeTypedTable(handle)
	s.epoch.Add(1)
	var kept int64
	for group := uint64(0); group <= old.mask; group++ {
		old.prefetchAhead(group)
		for full := old.ctrl(group).Load() & typedCtrlHigh; full != 0; full &= full - 1 {
			p := atomic.LoadPointer(old.slot(typedSlotPos(group, full)))
			if m.isIface() {
				if m.ifaceSealed((*typedEntry[K])(p)) {
					continue
				}
			} else if (dropRetired && m.retiredEntry(s, (*typedEntry[K])(p))) || m.sealed((*typedEntry[K])(p)) {
				continue
			}
			nt.placeFresh(p, m.entryHash((*typedEntry[K])(p)))
			kept++
		}
	}
	s.count.Store(kept)
	s.buried = 0
	m.releaseChargesLocked(s, shardIndex)
	atomic.StorePointer(m.entryCell(shardIndex), handle)
	s.epoch.Add(1)
	return nt
}

func typedGroupLoadFor(loadFactor float64) int {
	scaled := int(math.Round(loadFactor * typedMaxGroupLoad / defaultLoadFactor))
	return min(typedMaxGroupLoad, max(typedMinGroupLoad, scaled))
}

func (s *typedShard) packed(groups, groupLoad int) bool {
	live := int(s.count.Load())
	return live+s.buried+1 >= groups*groupLoad || (groups > s.floor && live*typedShrinkGroupRatio < groups)
}

func (s *typedShard) flatPacked(t typedTable) bool {
	groups := t.groups()
	return s.used+1 >= groups*typedFlatMaxLoad || (groups > s.floor && s.used&typedShrinkProbeMask == 0 && s.live(t)*typedShrinkGroupRatio < groups)
}

func (s *typedShard) crowded(t typedTable, groupLoad int) bool {
	if t.flat() {
		return s.flatPacked(t)
	}
	return s.packed(t.groups(), groupLoad)
}

func (s *typedShard) roomy(t typedTable) bool {
	if t.flat() {
		return s.used+1 < t.groups()*typedFlatSlots
	}
	return int(s.count.Load())+s.buried+1 < t.groups()*typedGroupSlots
}

func (m *TypedMap[K, V]) roomLocked(s *typedShard, shardIndex uint64, entryOnly bool) typedTable {
	t := m.tableAt(shardIndex)
	if t.flat() {
		if entryOnly {
			return m.promoteLocked(s, shardIndex, t)
		}
		if !s.flatPacked(t) {
			return t
		}
	} else if !s.packed(t.groups(), m.groupLoad) {
		return t
	}
	return m.regrowLocked(s, shardIndex, t)
}

func (m *TypedMap[K, V]) regrowLocked(s *typedShard, shardIndex uint64, t typedTable) typedTable {
	if now := m.now(); s.minDeadline.Load() <= now {
		if t = m.sweepLocked(s, shardIndex, t, now); !s.crowded(t, m.groupLoad) {
			return t
		}
	}
	want, flat := s.wantGroups(t), t.flat()
	if s.pending && s.roomy(t) {
		return t
	}
	if s.pending || want < typedOffLockGroups {
		return m.rebuildLocked(s, shardIndex, t, nil)
	}
	s.pending = true
	s.mu.Unlock()
	handle := newTable(want, flat)
	if !s.mu.TryLock() {
		s.lockContended()
	}
	s.pending = false
	t = m.tableAt(shardIndex)
	if !s.crowded(t, m.groupLoad) {
		return t
	}
	if t.flat() != flat || s.wantGroups(t) != want {
		handle = nil
	}
	return m.rebuildLocked(s, shardIndex, t, handle)
}

func (m *TypedMap[K, V]) insertLocked(s *typedShard, t typedTable, pos uint64, h uint64, key K, val *V, md *typedMeta, deadline int64) {
	if m.bounded {
		t, pos = m.admitLocked(s, t, pos, h, key)
	}
	if t.flat() {
		m.flatInsertLocked(s, t, pos, h, key, *val)
		return
	}
	if m.isIface() {
		if s.spare != nil && s.spareHash == h && m.reviveSpareLocked(s, t, pos, h, key, *val, md) {
			return
		}
		key = m.ifaceKey(key)
		m.markPopulated()
	}
	atomic.StorePointer(t.slot(pos), unsafe.Pointer(m.newEntry(s, h, key, val, m.metaFor(val, md, deadline), deadline)))
	t.occupy(pos, h)
	s.count.Add(1)
}

func (m *TypedMap[K, V]) replaceLocked(s *typedShard, t typedTable, pos uint64, old *typedEntry[K], val V, md *typedMeta, deadline int64) {
	if m.unburyLocked(s, old) {
		s.count.Add(1)
	}
	atomic.StorePointer(t.slot(pos), unsafe.Pointer(m.newEntry(s, m.entryHash(old), old.key, &val, md, deadline)))
}

func (m *TypedMap[K, V]) exchangeLocked(s *typedShard, t typedTable, idx uint64, e *typedEntry[K], val V, md *typedMeta, deadline, seenDeadline, now int64) (V, bool) {
	m.touch(e)
	if t.flat() {
		return m.flatExchangeLocked(s, e, val)
	}
	md = m.metaFor(&val, md, deadline)
	if !m.isMeta(e) {
		if s.timed {
			return m.exchangeTimedLocked(s, t, idx, e, val, md, deadline, seenDeadline, now)
		}
		if (!m.isIface() || m.ifaceFits(e, val)) && md == nil {
			return m.swapCell(e, val), true
		}
		prev := m.sealCell(e)
		m.replaceLocked(s, t, idx, e, val, md, deadline)
		return prev, true
	}
	prev, _, live := m.claimLocked(e)
	m.exchangeMetaLocked(s, t, idx, e, val, md, deadline)
	return prev, live
}

func (m *TypedMap[K, V]) exchangeMetaLocked(s *typedShard, t typedTable, idx uint64, e *typedEntry[K], val V, md *typedMeta, deadline int64) {
	if md == nil {
		m.sealCell(e)
		m.replaceLocked(s, t, idx, e, val, nil, deadline)
		return
	}
	m.installMeta(s, e, md)
}

func (m *TypedMap[K, V]) exchangeTimedLocked(s *typedShard, t typedTable, idx uint64, e *typedEntry[K], val V, md *typedMeta, deadline, seenDeadline, now int64) (V, bool) {
	cell := m.deadlineCell(e)
	cur := cell.Load()
	if cur == typedDeletedDeadline {
		return m.exchangeBuriedLocked(s, t, idx, e, val, md, deadline)
	}
	prev := m.sealCell(e)
	if cur == typedNever {
		m.replaceLocked(s, t, idx, e, val, md, deadline)
		return prev, true
	}
	next := deadline
	if md == nil && cur != seenDeadline {
		next = max(deadline, cur)
	}
	if typedExpired(cur, now) || typedExpired(cur, m.now()) || !cell.CompareAndSwap(cur, typedNever) {
		return m.exchangeTimedRetryLocked(s, t, idx, e, val, md, deadline, seenDeadline, now, prev)
	}
	if md == nil && next >= cur {
		if !m.isIface() || m.ifaceFits(e, val) {
			cell.Store(next)
			m.storeCell(e, val)
			return prev, true
		}
	}
	m.replaceLocked(s, t, idx, e, val, md, next)
	return prev, true
}

func (m *TypedMap[K, V]) exchangeBuriedLocked(s *typedShard, t typedTable, idx uint64, e *typedEntry[K], val V, md *typedMeta, deadline int64) (V, bool) {
	switch {
	case md != nil:
		m.replaceLocked(s, t, idx, e, val, md, deadline)
	case m.valPtr:
		m.reviveLocked(s, e, deadline)
		atomic.StorePointer(e.ptrCell(), toPointerWord(val))
	case m.holdsBits(e, val):
		m.reviveLocked(s, e, deadline)
	default:
		m.replaceLocked(s, t, idx, e, val, md, deadline)
	}
	var zero V
	return zero, false
}

func (m *TypedMap[K, V]) exchangeTimedRetryLocked(s *typedShard, t typedTable, idx uint64, e *typedEntry[K], val V, md *typedMeta, deadline, seenDeadline, now int64, prev V) (V, bool) {
	var zero V
	cell := m.deadlineCell(e)
	for {
		cur := cell.Load()
		if cur == typedNever {
			m.replaceLocked(s, t, idx, e, val, md, deadline)
			return prev, true
		}
		next := deadline
		if md == nil && cur != seenDeadline {
			next = max(deadline, cur)
		}
		if typedExpired(cur, now) || typedExpired(cur, m.now()) {
			if !claimDeadline(cell, cur) {
				continue
			}
			m.replaceLocked(s, t, idx, e, val, md, next)
			return zero, false
		}
		if !cell.CompareAndSwap(cur, typedNever) {
			continue
		}
		if md == nil && next >= cur {
			if !m.isIface() || m.ifaceFits(e, val) {
				cell.Store(next)
				m.storeCell(e, val)
				return prev, true
			}
		}
		m.replaceLocked(s, t, idx, e, val, md, next)
		return prev, true
	}
}

func (m *TypedMap[K, V]) sweepLocked(s *typedShard, shardIndex uint64, t typedTable, now int64) typedTable {
	earliest, meta, dead, spent := typedNever, false, int64(0), int64(0)
	s.minDeadline.Store(typedNever)
	for group := uint64(0); group <= t.mask; group++ {
		t.prefetchAhead(group)
		for full := t.ctrl(group).Load() & typedCtrlHigh; full != 0; full &= full - 1 {
			e := (*typedEntry[K])(atomic.LoadPointer(t.slot(typedSlotPos(group, full))))
			if m.isMeta(e) {
				md := e.metaCell().Load()
				if _, state := m.readEntry(e, now, false); state == typedStateDead {
					m.sealCell(e)
					dead++
					if md.hitLimited && md.hits.Load() <= 0 {
						spent++
					}
				} else {
					meta = true
					if md.expiring {
						earliest = min(earliest, md.expireAt.Load())
					}
				}
				continue
			}
			if !s.timed {
				continue
			}
			cell := m.deadlineCell(e)
			if m.isWide() {
				if claimLapsed(cell, now) {
					m.sealCell(e)
					dead++
				} else {
					earliest = min(earliest, cell.Load())
				}
				continue
			}
			switch deadline := cell.Load(); {
			case !typedExpired(deadline, now):
				earliest = min(earliest, deadline)
			case deadline == typedDeletedDeadline:
			case claimDeadline(cell, deadline) || deadlineRetired(cell.Load()):
				dead++
			default:
				earliest = min(earliest, cell.Load())
			}
		}
	}
	s.meta = meta
	lowerMinDeadline(&s.minDeadline, earliest)
	if dead == 0 && s.buried == 0 {
		return t
	}
	s.noteReclaimed(dead-spent, spent)
	if live := s.count.Load() - dead; live*typedSweepRebuildRatio < s.count.Load()+int64(s.buried) {
		s.count.Store(live)
		return m.rebuildDroppingLocked(s, shardIndex, t, nil, true)
	}
	for group := uint64(0); group <= t.mask; group++ {
		for full := t.ctrl(group).Load() & typedCtrlHigh; full != 0; full &= full - 1 {
			pos := typedSlotPos(group, full)
			if e := (*typedEntry[K])(atomic.LoadPointer(t.slot(pos))); m.isIface() {
				if m.ifaceSealed(e) {
					m.vacateLocked(s, t, pos)
				}
			} else if m.retiredEntry(s, e) || m.sealed(e) {
				m.vacateLocked(s, t, pos)
			}
		}
	}
	return t
}

func (m *TypedMap[K, V]) sealed(e *typedEntry[K]) bool {
	if m.isWide() {
		return wideSealed(e.val.Load())
	}
	if m.valPtr {
		return atomic.LoadPointer(e.ptrCell()) == typedSealPointer()
	}
	return e.val.Load() == typedSealBits
}

func (m *TypedMap[K, V]) vacateLocked(s *typedShard, t typedTable, pos uint64) {
	m.vacateHashedLocked(s, t, pos, m.entryHash((*typedEntry[K])(atomic.LoadPointer(t.slot(pos)))))
}

func (m *TypedMap[K, V]) vacateHashedLocked(s *typedShard, t typedTable, pos, h uint64) {
	s.vacated.Add(1)
	e := (*typedEntry[K])(atomic.LoadPointer(t.slot(pos)))
	t.release(pos, h)
	atomic.StorePointer(t.slot(pos), nil)
	if m.unburyLocked(s, e) {
		return
	}
	s.count.Add(-1)
	m.releaseChargesLocked(s, h&m.shardMask)
}

func (m *TypedMap[K, V]) retiredEntry(s *typedShard, e *typedEntry[K]) bool {
	return s.timed && !m.isWide() && deadlineRetired(m.deadlineCell(e).Load()) && (!s.meta || !m.isMeta(e))
}

func (m *TypedMap[K, V]) buriedEntry(e *typedEntry[K]) bool {
	return !m.isWide() && m.deadlineCell(e).Load() == typedDeletedDeadline && !m.isMeta(e)
}

func (m *TypedMap[K, V]) unburyLocked(s *typedShard, e *typedEntry[K]) bool {
	if s.buried == 0 || !m.buriedEntry(e) {
		return false
	}
	s.buried--
	return true
}

func (m *TypedMap[K, V]) deleteLocked(s *typedShard, t typedTable, idx, h uint64, e *typedEntry[K], prev *V) bool {
	if !s.timed || m.bounded || t.flat() || m.isWide() || m.isMeta(e) {
		return m.removeHashedLocked(s, t, idx, h, e, prev)
	}
	return m.buryLocked(s, t, idx, e, prev)
}

func (m *TypedMap[K, V]) buryLocked(s *typedShard, t typedTable, idx uint64, e *typedEntry[K], prev *V) bool {
	cell := m.deadlineCell(e)
	cur := cell.Load()
	switch cur {
	case typedNever:
		return m.removeLocked(s, t, idx, e, prev)
	case typedDeletedDeadline:
		return false
	}
	if m.valPtr {
		*prev = fromPointerWord[V](atomic.SwapPointer(e.ptrCell(), typedBuriedPointer()))
	} else {
		*prev, _ = m.loadCell(e)
	}
	now := m.now()
	for !cell.CompareAndSwap(cur, buriedDeadline(cur, now)) {
		cur = cell.Load()
	}
	if typedExpired(cur, now) {
		m.vacateLocked(s, t, idx)
		return false
	}
	s.buried++
	s.count.Add(-1)
	lowerMinDeadline(&s.minDeadline, typedDeletedDeadline)
	return true
}

func buriedDeadline(cur, now int64) int64 {
	if typedExpired(cur, now) {
		return typedExpiredDeadline
	}
	return typedDeletedDeadline
}

func (m *TypedMap[K, V]) reviveLocked(s *typedShard, e *typedEntry[K], deadline int64) {
	m.deadlineCell(e).Store(deadline)
	s.buried--
	s.count.Add(1)
}

func (m *TypedMap[K, V]) retiredDeadline(e *typedEntry[K]) int64 {
	cell := m.deadlineCell(e)
	if cur := cell.Load(); cur == typedNever || deadlineRetired(cur) {
		return cur
	}
	return cell.Swap(typedExpiredDeadline)
}

func (m *TypedMap[K, V]) retireTimedLocked(t typedTable) {
	t.visitEntries(func(p unsafe.Pointer) {
		if e := (*typedEntry[K])(p); !m.isMeta(e) {
			m.retiredDeadline(e)
		}
	})
}

func (t typedTable) visitEntries(visit func(p unsafe.Pointer)) {
	for group := uint64(0); group <= t.mask; group++ {
		for full := t.ctrl(group).Load() & typedCtrlHigh; full != 0; full &= full - 1 {
			visit(atomic.LoadPointer(t.slot(typedSlotPos(group, full))))
		}
	}
}

func (m *TypedMap[K, V]) removeLocked(s *typedShard, t typedTable, idx uint64, e *typedEntry[K], prev *V) bool {
	return m.removeHashedLocked(s, t, idx, m.entryHash(e), e, prev)
}

func (m *TypedMap[K, V]) removeHashedLocked(s *typedShard, t typedTable, idx, h uint64, e *typedEntry[K], prev *V) bool {
	if t.flat() {
		var live bool
		*prev, live = m.flatRemoveLocked(s, e)
		return live
	}
	live := true
	if m.isMeta(e) {
		*prev, _, live = m.claimLocked(e)
		m.sealCell(e)
	} else {
		if m.isIface() {
			*prev = m.ifaceRemoveCell(s, e, h)
		} else if m.isWide() {
			m.wideSeal(e, prev)
		} else {
			*prev = m.sealCell(e)
		}
		live = !s.timed || !typedExpired(m.retiredDeadline(e), m.now())
	}
	m.vacateHashedLocked(s, t, idx, h)
	return live
}

func (m *TypedMap[K, V]) lookup(key K, consume bool) (V, bool) {
	var h uint64
	switch {
	case unsafe.Sizeof(key) == unsafe.Sizeof(int64(0)) && m.flatValues():
		h = hashInt64(m.seed64, *(*int64)(unsafe.Pointer(&key)))
		if handle := atomic.LoadPointer(m.handleCell(h & m.shardMask)); handle != typedPromoted {
			shift := uintptr(handle) & typedHandleMask
			base := unsafe.Add(handle, -int(shift))
			group := int(h >> shift)
			ctrl := atomic.LoadUint64((*uint64)(unsafe.Add(base, group*typedWordBytes)))
			match := typedZeroLanes(ctrl ^ typedFlatTag(h)*typedLaneOnes)
			if match == 0 {
				if typedZeroLanes(ctrl) != 0 {
					var zero V
					return zero, false
				}
				return m.lookupCold(key, consume)
			}
			line := unsafe.Add(base, ^group*typedFlatLineBytes)
			touchLine(line)
			e := (*typedEntry[K])(unsafe.Add(line, bits.TrailingZeros64(match)-typedLaneTop))
			if e.key != key {
				return m.lookupCold(key, consume)
			}
			if b := e.val.Load(); !typedReservedBits(b) {
				return fromBits[V](b), true
			}
			return m.lookupCold(key, consume)
		}
	case unsafe.Sizeof(key) == unsafe.Sizeof(int64(0)) && m.keyKind == keyKindInt64:
		h = hashInt64(m.seed64, *(*int64)(unsafe.Pointer(&key)))
	case unsafe.Sizeof(key) == unsafe.Sizeof("") && m.keyKind == keyKindString:
		text := *(*string)(unsafe.Pointer(&key))
		if length := len(text); uint(length-hashMidStringMin) <= hashMidStringMax-hashMidStringMin {
			h = hashMidString(m.seed64, unsafe.Pointer(unsafe.StringData(text)), length)
		} else if uint(length-hashShortStringMin) < hashMidStringMin-hashShortStringMin {
			h = hashShortString(m.seed64, unsafe.Pointer(unsafe.StringData(text)), length)
		} else if uint(length-hashTinyStringMin) < hashShortStringMin-hashTinyStringMin {
			h = hashTinyString(m.seed64, unsafe.Pointer(unsafe.StringData(text)), length)
		} else {
			h = hashString(m.seed64, text)
		}
	default:
		return m.lookupCold(key, consume)
	}
	handle := atomic.LoadPointer(m.entryCell(h & m.shardMask))
	shift := uintptr(handle) & typedHandleMask
	g := unsafe.Add(unsafe.Add(handle, -int(shift)), int(h>>shift)*typedGroupBytes)
	slots := unsafe.Add(g, typedSlotBias)
	ctrl := atomic.LoadUint64((*uint64)(g))
	match := typedZeroBytes(ctrl ^ typedFingerprint(h)*typedCtrlOnes)
	if match == 0 {
		if ctrl>>typedOverflowShift == 0 {
			var zero V
			return zero, false
		}
		return m.lookupCold(key, consume)
	}
	e := (*typedEntry[K])(atomic.LoadPointer((*unsafe.Pointer)(unsafe.Add(slots, bits.TrailingZeros64(match)))))
	if e != nil && e.key == key {
		timed := m.timed.Load()
		if m.isWide() && m.wideBoxed() {
			if box := m.liveBox(e); box != nil {
				if !timed || !typedExpired(m.deadlineCell(e).Load(), m.now()) {
					return *(*V)(box), true
				}
				return m.readExpiring(e, *(*V)(box))
			}
		} else if m.isIface() {
			if v, live := m.ifaceLoad(e); live {
				if !timed || !typedExpired(m.deadlineCell(e).Load(), m.now()) {
					return v, true
				}
				return m.readExpiring(e, v)
			}
		} else if m.isWide() {
			var v V
			if state := m.wideReadInto(e, &v); wideLive(state) {
				if !timed || !typedExpired(m.deadlineCell(e).Load(), m.now()) {
					return v, true
				}
				return m.readExpiring(e, v)
			}
		} else if m.valPtr {
			if p := atomic.LoadPointer(e.ptrCell()); !typedReservedPointer(p) {
				if !timed || !typedExpired(m.deadlineCell(e).Load(), m.now()) {
					return fromPointerWord[V](p), true
				}
				return m.readExpiring(e, fromPointerWord[V](p))
			}
		} else if b := e.val.Load(); !typedReservedBits(b) {
			if !timed || !typedExpired(m.deadlineCell(e).Load(), m.now()) {
				return fromBits[V](b), true
			}
			return m.readExpiring(e, fromBits[V](b))
		}
	}
	return m.lookupCold(key, consume)
}

const typedSealedReadRetries = 4

func (m *TypedMap[K, V]) lookupCold(key K, consume bool) (V, bool) {
	for spins := 0; ; spins++ {
		v, state, h := m.lookupUnlocked(key, consume)
		switch {
		case state == typedStateLive:
			return v, true
		case state == typedStateDead:
			var zero V
			return zero, false
		case spins == typedSealedReadRetries:
			return m.lookupLocked(h, key, consume)
		}
		typedWideBackoff(spins)
	}
}

func (m *TypedMap[K, V]) lookupUnlocked(key K, consume bool) (V, uint8, uint64) {
	var zero V
	if m.flat {
		h := m.hash(key)
		switch v, state := m.flatLookup(h, key); state {
		case typedStateLive, typedStateDead, typedStateSealed:
			return v, state, h
		}
	}
	e, h, _ := m.seekCold(key)
	if e == nil {
		return zero, typedStateDead, h
	}
	if !m.isWide() {
		timed := m.timed.Load()
		if v, live := m.loadCell(e); live {
			if timed && m.expired(e, m.now()) {
				return zero, typedStateDead, h
			}
			return v, typedStateLive, h
		}
	}
	if m.isWide() || m.valPtr || m.isMeta(e) {
		if v, state := m.readEntry(e, typedNowUnread, consume); state != typedStateSealed {
			return v, state, h
		}
	}
	return zero, typedStateSealed, h
}

func (m *TypedMap[K, V]) lookupLocked(h uint64, key K, consume bool) (V, bool) {
	shardIndex := h & m.shardMask
	s := &m.shards[shardIndex]
	if !s.mu.TryLock() {
		s.lockContended()
	}
	e, _ := m.locate(m.tableAt(shardIndex), h, key)
	var v V
	state := typedStateDead
	if e != nil {
		v, state = m.readEntry(e, typedNowUnread, consume)
	}
	s.mu.Unlock()
	if state != typedStateLive {
		var zero V
		return zero, false
	}
	return v, true
}

// Load returns the value stored for key and true, or the zero V and false when
// the key is absent.
//
// Example, key present:
//
//	v, ok := m.Load("hits") // v is the stored value, ok is true
//
// Example, key absent:
//
//	v, ok := m.Load("missing") // v is the zero value, ok is false
func (m *TypedMap[K, V]) Load(key K) (V, bool) {
	return m.lookup(key, true)
}

// Store sets key to val, inserting a new entry or replacing an existing one.
// Replacing the value of an existing key is lock-free, and allocation-free for
// values of up to 64 bytes.
//
// Example, insert then update an int64 value:
//
//	m.Store("hits", 1)
//	m.Store("hits", 2) // replaces in place
//
// Example, store a pointer value:
//
//	m.Store("sess", &Session{ID: 7})
func (m *TypedMap[K, V]) Store(key K, val V) {
	if m.isIface() {
		m.ifaceStoreKey(key, val)
		return
	}
	e, h, _ := m.seek(key)
	if e != nil {
		timed := m.timed.Load()
		if m.isWide() {
			if m.wideStore(e, &val, timed) {
				return
			}
		} else if m.valPtr {
			cell := e.ptrCell()
			next := toPointerWord(val)
			for {
				old := atomic.LoadPointer(cell)
				if typedReservedPointer(old) || (timed && !m.permanent(e)) {
					break
				}
				if atomic.CompareAndSwapPointer(cell, old, next) {
					m.touch(e)
					return
				}
			}
		} else if next := toBits(val); !typedReservedBits(next) {
			for {
				old := e.val.Load()
				if typedReservedBits(old) || (timed && !m.permanent(e)) {
					break
				}
				if e.val.CompareAndSwap(old, next) {
					m.touch(e)
					return
				}
			}
		}
	}
	m.storeLocked(h, key, &val, nil, typedNever, typedNowUnread, typedNowUnread)
}

func (m *TypedMap[K, V]) storeTTL(key K, val V, ttl time.Duration) {
	m.ensureTimed()
	m.maybeStartCleaner()
	e, h, slot := m.seek(key)
	seenDeadline := m.deadlineOf(e)
	deadline := m.writeDeadline(ttl)
	now := m.now()
	if m.isIface() && m.ifaceRefresh(e, val, seenDeadline, deadline, now) {
		return
	}
	if e != nil && !m.isWide() && m.holdsBits(e, val) && m.refreshInPlace(e, seenDeadline, deadline, now) {
		return
	}
	if _, _, done := m.exchangeFound(e, h, slot, val, deadline, seenDeadline, now); !done {
		m.storeLocked(h, key, &val, nil, deadline, seenDeadline, now)
	}
}

func (m *TypedMap[K, V]) exchangeFound(found *typedEntry[K], h uint64, slot *unsafe.Pointer, val V, deadline, seenDeadline, now int64) (V, bool, bool) {
	var zero V
	if found == nil || slot == nil {
		return zero, false, false
	}
	shardIndex := h & m.shardMask
	s := &m.shards[shardIndex]
	if !s.mu.TryLock() {
		s.lockContended()
	}
	t := m.tableAt(shardIndex)
	if idx := t.posOf(slot); t.owns(unsafe.Pointer(found), slot, idx) {
		prev, live := m.exchangeLocked(s, t, idx, found, val, nil, deadline, seenDeadline, now)
		s.mu.Unlock()
		return prev, live, true
	}
	s.mu.Unlock()
	return zero, false, false
}

func (m *TypedMap[K, V]) storeLocked(h uint64, key K, val *V, md *typedMeta, deadline, seenDeadline, now int64) {
	shardIndex := h & m.shardMask
	s := &m.shards[shardIndex]
	if !s.mu.TryLock() {
		s.lockContended()
	}
	t := m.roomLocked(s, shardIndex, m.needsEntry(*val, md))
	if e, idx := m.locate(t, h, key); e == nil {
		m.insertLocked(s, t, idx, h, key, val, md, deadline)
	} else {
		m.exchangeLocked(s, t, idx, e, *val, md, deadline, seenDeadline, now)
	}
	s.mu.Unlock()
}

// Delete removes key and returns the previous value with true, or the zero V and
// false if the key was absent.
//
// Example, deleting a present key:
//
//	prev, existed := m.Delete("hits") // existed is true
//
// Example, deleting an absent key:
//
//	_, existed := m.Delete("missing") // existed is false
func (m *TypedMap[K, V]) Delete(key K) (V, bool) {
	if found, h, slot := m.seek(key); found != nil {
		shardIndex := h & m.shardMask
		if m.flat {
			if prev, state := m.flatDelete(shardIndex, found); state != typedStateSealed {
				return prev, state == typedStateLive
			}
		}
		s := &m.shards[shardIndex]
		if !s.mu.TryLock() {
			s.lockContended()
		}
		t := m.tableAt(shardIndex)
		e, idx := found, t.posOf(slot)
		if !t.owns(unsafe.Pointer(found), slot, idx) {
			e, idx = m.locate(t, h, key)
		}
		if e != nil {
			var prev V
			live := m.deleteLocked(s, t, idx, h, e, &prev)
			s.mu.Unlock()
			if live {
				return prev, true
			}
			var zero V
			return zero, false
		}
		s.mu.Unlock()
	}
	var zero V
	return zero, false
}

type typedScanCursor struct {
	origin      uint64
	step        uint64
	clusterStep uint64
	whole       bool
}

func (t typedTable) scanOrigin() (uint64, bool) {
	for group := t.mask; ; group-- {
		if ctrl := t.ctrl(group).Load(); ctrl>>typedOverflowShift == 0 && typedZeroBytes(ctrl) != 0 {
			return (group + 1) & t.mask, false
		}
		if group == 0 {
			return 0, true
		}
	}
}

func clusterEnds(whole bool, ctrl uint64) bool {
	return !whole && overflowFree(ctrl)
}

func overflowFree(ctrl uint64) bool {
	return ctrl>>typedOverflowShift == 0
}

func (c *typedScanCursor) group(t typedTable) uint64 {
	return (c.origin + c.step) & t.mask
}

func (c *typedScanCursor) foreign(t typedTable, h uint64) bool {
	if c.whole {
		return false
	}
	homeStep := (h>>t.shift - c.origin) & t.mask
	return homeStep < c.clusterStep || homeStep > c.step
}

type typedScanBatch struct {
	slots  [typedScanBatchSlots + typedWordBytes]uint8
	ends   [typedScanBatchGroups]uint8
	closed uint16
	base   uint64
}

var typedScanSlotRuns = buildScanSlotRuns()

func buildScanSlotRuns() (runs [typedGroupFullMask + 1]uint64) {
	for full := range runs {
		n := 0
		for slot := range typedGroupSlots {
			if full>>slot&1 != 0 {
				runs[full] |= uint64(slot+1) << (n * typedByteBits)
				n++
			}
		}
		runs[full] |= uint64(n) << typedOverflowShift
	}
	return runs
}

func (t typedTable) gatherScan(group, remaining uint64, b *typedScanBatch) int {
	groups := int(min(typedScanBatchGroups, remaining, t.mask+1-group))
	b.base = group * typedGroupWords
	if t.mask >= typedPrefetchMinMask {
		t.prefetchRun(group+typedScanAheadGroups, groups)
	}
	n, closed, bias := 0, uint16(0), uint64(0)
	for g := range groups {
		ctrl := t.ctrl(group).Load()
		run := typedScanSlotRuns[(ctrl&typedCtrlHigh)*typedFullBitsGather>>typedOverflowShift&typedGroupFullMask]
		binary.LittleEndian.PutUint64(b.slots[n&typedScanSlotIndexMask:], run+bias)
		n += int(run >> typedOverflowShift)
		b.ends[g] = uint8(n)
		if overflowFree(ctrl) {
			closed |= 1 << g
		}
		bias += typedGroupWords * typedCtrlOnes
		group++
	}
	b.closed = closed
	return groups
}

func (b *typedScanBatch) clusterTail(whole bool) (int, int) {
	ended := bits.Len16(b.closed)
	if whole || ended == 0 {
		return 0, 0
	}
	return ended, int(b.ends[ended-1])
}

func appendLive[K comparable](cluster, seen []*typedEntry[K]) []*typedEntry[K] {
	for _, e := range seen {
		if e != nil {
			cluster = append(cluster, e)
		}
	}
	return cluster
}

func carryCluster[K comparable](cluster []*typedEntry[K], c *typedScanCursor, b *typedScanBatch, seen []*typedEntry[K]) []*typedEntry[K] {
	ended, from := b.clusterTail(c.whole)
	if ended > 0 {
		cluster, c.clusterStep = cluster[:0], c.step+uint64(ended)
	}
	return appendLive(cluster, seen[from:])
}

func (m *TypedMap[K, V]) scanShard(shardIndex uint64, now int64, visitor func(key K, value V) bool) bool {
	s := &m.shards[shardIndex]
	seq := s.vacated.Load()
	t := m.viewAt(shardIndex)
	if t.flat() {
		return m.flatScan(t, visitor)
	}
	origin, whole := t.scanOrigin()
	if m.isWide() && m.wideBoxed() {
		return m.scanBoxed(shardIndex, t, seq, now, typedScanCursor{origin: origin, whole: whole}, visitor)
	}
	if m.isIface() {
		return m.scanIface(shardIndex, t, seq, now, typedScanCursor{origin: origin, whole: whole}, visitor)
	}
	var clusterBuf [typedScanInline]*typedEntry[K]
	cluster := clusterBuf[:0]
	var batch typedScanBatch
	var seen [typedScanBatchEntries]*typedEntry[K]
	c := typedScanCursor{origin: origin, whole: whole}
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
			if !m.isWide() {
				if v, live := m.loadCell(e); live && m.unexpiredAt(e, timed, now) {
					if !visitor(e.key, v) {
						return false
					}
					continue
				}
			} else if state := e.val.Load(); (*typedWideCell[V])(nil).unrolled() && wideSettled(state) {
				var cell typedWideCell[V]
				src, pointerBits := m.liveCell(e, state), m.wideLayout.pointerBits
				loadWideWord(&cell, src, 0, pointerBits)
				loadWideWord(&cell, src, 1, pointerBits)
				loadWideWord(&cell, src, 2, pointerBits)
				loadWideWord(&cell, src, 3, pointerBits)
				loadWideWord(&cell, src, 4, pointerBits)
				loadWideWord(&cell, src, 5, pointerBits)
				loadWideWord(&cell, src, 6, pointerBits)
				loadWideWord(&cell, src, 7, pointerBits)
				if e.val.Load() == state && m.unexpiredAt(e, timed, now) {
					if !visitor(e.key, cell.v) {
						return false
					}
					continue
				}
			}
			if !m.visitEntry(shardIndex, e, now, visitor) {
				return false
			}
		}
		cluster = carryCluster(cluster, &c, &batch, seen[:n])
		c.step += uint64(groups)
	}
	return true
}

func (m *TypedMap[K, V]) unexpiredAt(e *typedEntry[K], timed bool, now int64) bool {
	return !timed || !typedExpired(m.deadlineCell(e).Load(), now)
}

func (m *TypedMap[K, V]) scanBoxed(shardIndex uint64, t typedTable, seq uint64, now int64, c typedScanCursor, visitor func(key K, value V) bool) bool {
	s := &m.shards[shardIndex]
	var clusterBuf [typedScanInline]*typedEntry[K]
	cluster := clusterBuf[:0]
	var seen [typedGroupSlots]*typedEntry[K]
	for ; c.step <= t.mask; c.step++ {
		group := c.group(t)
		t.prefetchAhead(group)
		m.prefetchBoxes(t, (group+1)&t.mask)
		ctrl := t.ctrl(group).Load()
		n := 0
		for full := ctrl & typedCtrlHigh; full != 0; full &= full - 1 {
			e := (*typedEntry[K])(atomic.LoadPointer(t.slot(typedSlotPos(group, full))))
			if e == nil {
				continue
			}
			if s.vacated.Load() != seq {
				return m.scanMoving(shardIndex, t, now, c, append(cluster, seen[:n]...), full, visitor)
			}
			seen[n] = e
			n++
			var cell typedWideCell[V]
			timed := m.timed.Load()
			if wideLive(m.boxReadInto(e, &cell.v)) && m.unexpiredAt(e, timed, now) {
				if !visitor(e.key, cell.v) {
					return false
				}
				continue
			}
			if !m.visitEntry(shardIndex, e, now, visitor) {
				return false
			}
		}
		if clusterEnds(c.whole, ctrl) {
			cluster, c.clusterStep = cluster[:0], c.step+1
		} else {
			cluster = append(cluster, seen[:n]...)
		}
	}
	return true
}

func (m *TypedMap[K, V]) scanMoving(shardIndex uint64, t typedTable, now int64, c typedScanCursor, cluster []*typedEntry[K], pending uint64, visitor func(key K, value V) bool) bool {
	var hashBuf [typedScanInline]uint64
	hashes := hashBuf[:0]
	for ; c.step <= t.mask; c.step++ {
		group := c.group(t)
		t.prefetchAhead(group)
		ctrl := t.ctrl(group).Load()
		from := len(cluster)
		cluster = gatherSlots(t, group, ctrl&pending, cluster)
		hashes = m.extendHashes(cluster, hashes)
		for i := from; i < len(cluster); i++ {
			if c.foreign(t, hashes[i]) || repeatsEarlier(cluster, hashes, i) {
				continue
			}
			if !m.visitEntry(shardIndex, cluster[i], now, visitor) {
				return false
			}
		}
		if clusterEnds(c.whole, ctrl) {
			cluster, hashes, c.clusterStep = cluster[:0], hashes[:0], c.step+1
		}
		pending = typedCtrlHigh
	}
	return true
}

func gatherSlots[K comparable](t typedTable, group, full uint64, entries []*typedEntry[K]) []*typedEntry[K] {
	for ; full != 0; full &= full - 1 {
		if e := (*typedEntry[K])(atomic.LoadPointer(t.slot(typedSlotPos(group, full)))); e != nil {
			entries = append(entries, e)
		}
	}
	return entries
}

func (m *TypedMap[K, V]) extendHashes(entries []*typedEntry[K], hashes []uint64) []uint64 {
	for i := len(hashes); i < len(entries); i++ {
		hashes = append(hashes, m.entryHash(entries[i]))
	}
	return hashes
}

func repeatsEarlier[K comparable](entries []*typedEntry[K], hashes []uint64, i int) bool {
	for j := 0; j < i; j++ {
		if hashes[j] == hashes[i] && entries[j].key == entries[i].key {
			return true
		}
	}
	return false
}

func (m *TypedMap[K, V]) visitEntry(shardIndex uint64, e *typedEntry[K], now int64, visitor func(key K, value V) bool) bool {
	if m.isIface() {
		return m.ifaceVisitEntry(shardIndex, e, now, visitor)
	}
	timed := m.timed.Load()
	if m.isWide() {
		var v V
		if wideLive(m.wideReadInto(e, &v)) {
			return (timed && m.expired(e, now)) || visitor(e.key, v)
		}
	} else if v, live := m.loadCell(e); live {
		return (timed && m.expired(e, now)) || visitor(e.key, v)
	}
	v, live := m.scanSlow(shardIndex, e, now)
	return !live || visitor(e.key, v)
}

func (m *TypedMap[K, V]) scanSlow(shardIndex uint64, e *typedEntry[K], now int64) (V, bool) {
	v, state := m.readEntry(e, now, false)
	if state == typedStateSealed {
		return m.lookupCold(e.key, false)
	}
	return v, state == typedStateLive
}

// Range calls visitor for each live key/value pair, stopping early if visitor
// returns false. Iteration order is unspecified, and under concurrent writes
// Range observes an eventually consistent view rather than a locked snapshot.
//
// Example, visit every entry:
//
//	m.Range(func(k string, v int64) bool {
//		fmt.Println(k, v)
//		return true
//	})
//
// Example, stop at the first match:
//
//	m.Range(func(k string, v int64) bool {
//		return v != target // returning false stops iteration
//	})
func (m *TypedMap[K, V]) Range(visitor func(key K, value V) bool) {
	now := m.now()
	for shardIndex := range m.shards {
		if !m.scanShard(uint64(shardIndex), now, visitor) {
			return
		}
	}
}

const typedStatsStride = 128

type typedPaddedShardStats struct {
	typedShardStats
	_ [typedStatsStride - unsafe.Sizeof(typedShardStats{})]byte
}

type typedEngineStats struct {
	shards            int
	slotCapacity      int
	liveEntries       int64
	maxShardLive      int64
	resizes           int64
	writerSpins       int64
	cleanupRuns       int64
	cleanupSkips      int64
	expiredDeletes    int64
	hitDeletes        int64
	evictions         int64
	trackedKeyBytes   int64
	trackedValueBytes int64
	tableBytes        int64
	entryBytes        int64
	overheadBytes     int64
	residentBytes     int64
}

func (m *TypedMap[K, V]) withEngineStats() *TypedMap[K, V] {
	stats := make([]typedPaddedShardStats, len(m.shards))
	for i := range m.shards {
		m.shards[i].stats = &stats[i].typedShardStats
	}
	return m
}

func (m *TypedMap[K, V]) engineStats() typedEngineStats {
	st := typedEngineStats{
		shards:       len(m.shards),
		cleanupRuns:  m.cleanupRuns.Load(),
		cleanupSkips: m.cleanupSkips.Load(),
		evictions:    m.evictions(),
	}
	stride := int64(m.plainStride)
	if m.timed.Load() {
		stride = int64(m.timedStride)
	}
	for i := range m.shards {
		t := m.viewAt(uint64(i))
		live := int64(m.settledLive(uint64(i)))
		st.slotCapacity += t.slotCapacity()
		st.liveEntries += live
		st.maxShardLive = max(st.maxShardLive, live)
		st.tableBytes += t.footprint()
		if !t.flat() {
			st.entryBytes += live * stride
		}
		if c := m.shards[i].stats; c != nil {
			st.resizes += c.resizes.Load()
			st.writerSpins += c.writerSpins.Load()
			st.expiredDeletes += c.expiredDeletes.Load()
			st.hitDeletes += c.hitDeletes.Load()
			st.trackedKeyBytes += m.heldKeyBytes(uint64(i))
			st.trackedValueBytes += c.trackedValueBytes.Load()
		}
	}
	st.overheadBytes = st.tableBytes + st.entryBytes
	st.residentBytes = st.trackedKeyBytes + st.trackedValueBytes + st.overheadBytes
	return st
}

// Len returns the number of entries currently in the map. Entries whose TTL or
// hit budget has run out are counted until cleanup removes them.
func (m *TypedMap[K, V]) Len() int {
	if !m.flat {
		return sumShardCounts(m.shards)
	}
	total := 0
	for shardIndex := range m.shards {
		total += m.settledLive(uint64(shardIndex))
	}
	return total
}

const (
	typedShardBytes = unsafe.Sizeof(typedShard{})
	typedLenUnroll  = 4
)

func sumShardCounts(shards []typedShard) int {
	n := len(shards)
	var a, b, c, d int64
	for n%typedLenUnroll != 0 {
		n--
		a += shards[n].count.Load()
	}
	if n == 0 {
		return int(a)
	}
	count := unsafe.Pointer(&shards[0].count)
	for blocks := n / typedLenUnroll; ; blocks-- {
		a += (*atomic.Int64)(count).Load()
		b += (*atomic.Int64)(unsafe.Add(count, typedShardBytes)).Load()
		c += (*atomic.Int64)(unsafe.Add(count, 2*typedShardBytes)).Load()
		d += (*atomic.Int64)(unsafe.Add(count, 3*typedShardBytes)).Load()
		if blocks == 1 {
			return int(a + b + c + d)
		}
		count = unsafe.Add(count, typedLenUnroll*typedShardBytes)
	}
}
