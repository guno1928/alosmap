package alosmap

import (
	"math/bits"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"
)

type typedWideCell[V any] struct {
	_ [0]uintptr
	v V
}

type typedWideEntry[K comparable, V any] struct {
	entry typedEntry[K]
	cell  typedWideCell[V]
}

type typedWideHashedEntry[K comparable, V any] struct {
	hashed typedHashedEntry[K]
	cell   typedWideCell[V]
}

type typedWideCellPair[V any] struct {
	cells [2]typedWideCell[V]
}

type typedWideSpare[V any] struct {
	cell typedWideCell[V]
	_    [typedCacheLineBytes]byte
}

type typedWideSpares[V any] struct {
	slots    atomic.Pointer[[]*typedWideSpare[V]]
	overflow atomic.Pointer[typedWideSpare[V]]
	mu       sync.Mutex
}

type typedWideTimedEntry[K comparable, V any] struct {
	wide     typedWideEntry[K, V]
	deadline atomic.Int64
}

type typedWideHashedTimedEntry[K comparable, V any] struct {
	wide     typedWideHashedEntry[K, V]
	deadline atomic.Int64
}

type typedBoxEntry[K comparable] struct {
	entry typedEntry[K]
	box   unsafe.Pointer
}

type typedBoxHashedEntry[K comparable] struct {
	hashed typedHashedEntry[K]
	box    unsafe.Pointer
}

type typedBoxTimedEntry[K comparable] struct {
	boxed    typedBoxEntry[K]
	deadline atomic.Int64
}

type typedBoxHashedTimedEntry[K comparable] struct {
	boxed    typedBoxHashedEntry[K]
	deadline atomic.Int64
}

type typedWideLayout struct {
	cellOff      uintptr
	cellBytes    uintptr
	pointerWords []uint64
	pointerBits  uint64
	dual         bool
}

type typedWideToken struct {
	state uint64
	box   unsafe.Pointer
}

const (
	typedWideBusyBit          uint64 = 1
	typedWideParkedBit        uint64 = 2
	typedWideSpareShift              = 2
	typedWideSpareBits               = 16
	typedWideSpareOverflow           = 1<<typedWideSpareBits - 1
	typedWideGenStep          uint64 = 1 << (typedWideSpareShift + typedWideSpareBits)
	typedWideGenMask          uint64 = typedWideSealedBit - typedWideGenStep
	typedWideSealedBit        uint64 = 1 << 61
	typedWideSealedEnd        uint64 = typedWideSealedBit << 1
	typedWideYieldSpins              = 8
	typedWideWordBytes               = unsafe.Sizeof(uintptr(0))
	typedWideMaskBits                = 64
	typedWideInlineMaxSize           = 64
	typedWideUnrolledWords           = 8
	typedWideDualMaxSize             = 32
	typedWideDualPointerWords        = 2
	typedBoxLiveState         uint64 = 0
	typedCacheLineBytes              = 64
)

func isWideValue[V any]() bool {
	var zero V
	size := unsafe.Sizeof(zero)
	return size > typedWordBytes || (valueHasPointer[V]() && size != unsafe.Sizeof(unsafe.Pointer(nil)))
}

func wideBoxedSize(size uintptr) bool {
	return size > typedWideInlineMaxSize
}

func newTypedWideLayout[K comparable, V any](bare bool) (layout typedWideLayout, plainStride, timedOff, timedStride uintptr) {
	var zero V
	if wideBoxedSize(unsafe.Sizeof(zero)) {
		return newTypedBoxLayout[K](bare, layout)
	}
	layout.pointerWords = typedPointerWords(reflect.TypeFor[V](), unsafe.Sizeof(typedWideCell[V]{}))
	layout.pointerBits = firstMaskWord(layout.pointerWords)
	layout.cellBytes = unsafe.Sizeof(typedWideCell[V]{})
	if wideDualSize(unsafe.Sizeof(zero)) && layout.pointerWords == nil || pointerWordCount(layout.pointerWords) >= typedWideDualPointerWords {
		layout.dual = true
		return newTypedDualLayout[K, V](bare, layout)
	}
	if bare {
		layout.cellOff = unsafe.Offsetof(typedWideEntry[K, V]{}.cell)
		return layout, unsafe.Sizeof(typedWideEntry[K, V]{}),
			unsafe.Offsetof(typedWideTimedEntry[K, V]{}.deadline), unsafe.Sizeof(typedWideTimedEntry[K, V]{})
	}
	layout.cellOff = unsafe.Offsetof(typedWideHashedEntry[K, V]{}.cell)
	return layout, unsafe.Sizeof(typedWideHashedEntry[K, V]{}),
		unsafe.Offsetof(typedWideHashedTimedEntry[K, V]{}.deadline), unsafe.Sizeof(typedWideHashedTimedEntry[K, V]{})
}

func firstMaskWord(mask []uint64) uint64 {
	if len(mask) == 0 {
		return 0
	}
	return mask[0]
}

func pointerWordCount(mask []uint64) int {
	count := 0
	for _, word := range mask {
		count += bits.OnesCount64(word)
	}
	return count
}

func wideDualSize(size uintptr) bool {
	return size <= typedWideDualMaxSize
}

func newTypedDualLayout[K comparable, V any](bare bool, layout typedWideLayout) (typedWideLayout, uintptr, uintptr, uintptr) {
	if bare {
		layout.cellOff = unsafe.Offsetof(typedWideEntry[K, typedWideCellPair[V]]{}.cell)
		return layout, unsafe.Sizeof(typedWideEntry[K, typedWideCellPair[V]]{}),
			unsafe.Offsetof(typedWideTimedEntry[K, typedWideCellPair[V]]{}.deadline), unsafe.Sizeof(typedWideTimedEntry[K, typedWideCellPair[V]]{})
	}
	layout.cellOff = unsafe.Offsetof(typedWideHashedEntry[K, typedWideCellPair[V]]{}.cell)
	return layout, unsafe.Sizeof(typedWideHashedEntry[K, typedWideCellPair[V]]{}),
		unsafe.Offsetof(typedWideHashedTimedEntry[K, typedWideCellPair[V]]{}.deadline), unsafe.Sizeof(typedWideHashedTimedEntry[K, typedWideCellPair[V]]{})
}

func newTypedBoxLayout[K comparable](bare bool, layout typedWideLayout) (typedWideLayout, uintptr, uintptr, uintptr) {
	if bare {
		layout.cellOff = unsafe.Offsetof(typedBoxEntry[K]{}.box)
		return layout, unsafe.Sizeof(typedBoxEntry[K]{}),
			unsafe.Offsetof(typedBoxTimedEntry[K]{}.deadline), unsafe.Sizeof(typedBoxTimedEntry[K]{})
	}
	layout.cellOff = unsafe.Offsetof(typedBoxHashedEntry[K]{}.box)
	return layout, unsafe.Sizeof(typedBoxHashedEntry[K]{}),
		unsafe.Offsetof(typedBoxHashedTimedEntry[K]{}.deadline), unsafe.Sizeof(typedBoxHashedTimedEntry[K]{})
}

func (m *TypedMap[K, V]) allocWidePlain(count int) *typedEntry[K] {
	switch {
	case m.wideBoxed() && m.bare:
		return (*typedEntry[K])(unsafe.Pointer(unsafe.SliceData(make([]typedBoxEntry[K], count))))
	case m.wideBoxed():
		return (*typedEntry[K])(unsafe.Pointer(unsafe.SliceData(make([]typedBoxHashedEntry[K], count))))
	case m.wideDual() && m.bare:
		return (*typedEntry[K])(unsafe.Pointer(unsafe.SliceData(make([]typedWideEntry[K, typedWideCellPair[V]], count))))
	case m.wideDual():
		return (*typedEntry[K])(unsafe.Pointer(unsafe.SliceData(make([]typedWideHashedEntry[K, typedWideCellPair[V]], count))))
	case m.bare:
		return (*typedEntry[K])(unsafe.Pointer(unsafe.SliceData(make([]typedWideEntry[K, V], count))))
	default:
		return (*typedEntry[K])(unsafe.Pointer(unsafe.SliceData(make([]typedWideHashedEntry[K, V], count))))
	}
}

func (m *TypedMap[K, V]) allocWideTimed(count int) unsafe.Pointer {
	switch {
	case m.wideBoxed() && m.bare:
		return unsafe.Pointer(unsafe.SliceData(make([]typedBoxTimedEntry[K], count)))
	case m.wideBoxed():
		return unsafe.Pointer(unsafe.SliceData(make([]typedBoxHashedTimedEntry[K], count)))
	case m.wideDual() && m.bare:
		return unsafe.Pointer(unsafe.SliceData(make([]typedWideTimedEntry[K, typedWideCellPair[V]], count)))
	case m.wideDual():
		return unsafe.Pointer(unsafe.SliceData(make([]typedWideHashedTimedEntry[K, typedWideCellPair[V]], count)))
	case m.bare:
		return unsafe.Pointer(unsafe.SliceData(make([]typedWideTimedEntry[K, V], count)))
	default:
		return unsafe.Pointer(unsafe.SliceData(make([]typedWideHashedTimedEntry[K, V], count)))
	}
}

func typedPointerWords(t reflect.Type, cellBytes uintptr) []uint64 {
	if !typeHasPointer(t) {
		return nil
	}
	words := cellBytes / typedWideWordBytes
	mask := make([]uint64, (words+typedWideMaskBits-1)/typedWideMaskBits)
	markPointerWords(t, 0, mask)
	return mask
}

func markPointerWords(t reflect.Type, offset uintptr, mask []uint64) {
	switch t.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.Chan, reflect.Map,
		reflect.Func, reflect.Slice, reflect.String:
		setPointerWord(mask, offset)
	case reflect.Interface:
		setPointerWord(mask, offset+typedWideWordBytes)
	case reflect.Array:
		if elem := t.Elem(); typeHasPointer(elem) {
			for i := 0; i < t.Len(); i++ {
				markPointerWords(elem, offset+uintptr(i)*elem.Size(), mask)
			}
		}
	case reflect.Struct:
		for i := 0; i < t.NumField(); i++ {
			field := t.Field(i)
			markPointerWords(field.Type, offset+field.Offset, mask)
		}
	}
}

func setPointerWord(mask []uint64, offset uintptr) {
	word := offset / typedWideWordBytes
	mask[word/typedWideMaskBits] |= 1 << (word % typedWideMaskBits)
}

func isPointerWord(mask []uint64, word uintptr) bool {
	return mask[word/typedWideMaskBits]>>(word%typedWideMaskBits)&1 != 0
}

func wideLive(state uint64) bool {
	return state < typedWideSealedBit
}

func wideSealed(state uint64) bool {
	return state-typedWideSealedBit < typedWideSealedEnd-typedWideSealedBit
}

func typedWideBackoff(spins int) {
	if spins < typedWideYieldSpins {
		spinPause()
		return
	}
	runtime.Gosched()
}

func (m *TypedMap[K, V]) isWide() bool {
	var zero V
	size := unsafe.Sizeof(zero)
	return size > typedWordBytes || size > unsafe.Sizeof(uintptr(0)) && m.wide
}

func (m *TypedMap[K, V]) flatValues() bool {
	return !m.isWide() && m.flat
}

func (m *TypedMap[K, V]) wideBoxed() bool {
	var zero V
	return wideBoxedSize(unsafe.Sizeof(zero))
}

func (m *TypedMap[K, V]) wideDual() bool {
	var zero V
	return !wideBoxedSize(unsafe.Sizeof(zero)) && m.wideLayout.dual
}

func (m *TypedMap[K, V]) inlineCell(e *typedEntry[K]) unsafe.Pointer {
	return unsafe.Add(unsafe.Pointer(e), m.wideLayout.cellOff)
}

func (m *TypedMap[K, V]) liveCell(e *typedEntry[K], state uint64) unsafe.Pointer {
	if m.wideDual() {
		return unsafe.Add(unsafe.Pointer(e), m.wideLayout.cellOff+uintptr(state/typedWideGenStep&1)*m.wideLayout.cellBytes)
	}
	return m.inlineCell(e)
}

func wideBusy(state uint64) bool {
	return state&typedWideBusyBit != 0
}

func wideParked(state uint64) bool {
	return state&typedWideParkedBit != 0
}

func parkedWideState(state uint64, index int) uint64 {
	return state | typedWideBusyBit | typedWideParkedBit | uint64(index)<<typedWideSpareShift
}

func nextWideGen(state uint64) uint64 {
	return (state&typedWideGenMask + typedWideGenStep) & typedWideGenMask
}

func spareIndex(state uint64) int {
	return int(state >> typedWideSpareShift & typedWideSpareOverflow)
}

func (m *TypedMap[K, V]) spareCell(state uint64) unsafe.Pointer {
	if index := spareIndex(state); index != typedWideSpareOverflow {
		return unsafe.Pointer(&(*m.spares.slots.Load())[index].cell)
	}
	return unsafe.Pointer(&m.spares.overflow.Load().cell)
}

func (m *TypedMap[K, V]) acquireSpare() (*typedWideSpare[V], int) {
	for {
		index := runtimeProcPin()
		if index >= typedWideSpareOverflow {
			runtimeProcUnpin()
			return m.lockOverflowSpare(), typedWideSpareOverflow
		}
		if slots := m.spares.slots.Load(); slots != nil && index < len(*slots) {
			return (*slots)[index], index
		}
		runtimeProcUnpin()
		m.growSpares(index)
	}
}

func (m *TypedMap[K, V]) releaseSpare(index int) {
	if index == typedWideSpareOverflow {
		m.spares.mu.Unlock()
		return
	}
	runtimeProcUnpin()
}

func (m *TypedMap[K, V]) growSpares(index int) {
	m.spares.mu.Lock()
	defer m.spares.mu.Unlock()
	var current []*typedWideSpare[V]
	if slots := m.spares.slots.Load(); slots != nil {
		current = *slots
	}
	if index < len(current) {
		return
	}
	grown := make([]*typedWideSpare[V], max(index+1, runtime.GOMAXPROCS(0)))
	copy(grown, current)
	for i := len(current); i < len(grown); i++ {
		grown[i] = new(typedWideSpare[V])
	}
	m.spares.slots.Store(&grown)
}

func (m *TypedMap[K, V]) lockOverflowSpare() *typedWideSpare[V] {
	m.spares.mu.Lock()
	if spare := m.spares.overflow.Load(); spare != nil {
		return spare
	}
	spare := new(typedWideSpare[V])
	m.spares.overflow.Store(spare)
	return spare
}

func wordShaped[V any](v *V) bool {
	return unsafe.Sizeof(*v)%typedWideWordBytes == 0 && unsafe.Alignof(*v) >= typedWideWordBytes
}

func wideCopyTarget[V any](dst *V, img *typedWideCell[V]) *typedWideCell[V] {
	if wordShaped(dst) {
		return (*typedWideCell[V])(unsafe.Pointer(dst))
	}
	return img
}

func finishWideCopy[V any](dst *V, img *typedWideCell[V]) {
	if !wordShaped(dst) {
		*dst = img.v
	}
}

func loadWideWord[V any](dst *typedWideCell[V], cell unsafe.Pointer, word uintptr, pointerBits uint64) {
	off := word * typedWideWordBytes
	if off >= unsafe.Sizeof(*dst) {
		return
	}
	if pointerBits>>word&1 != 0 {
		*(*unsafe.Pointer)(unsafe.Add(unsafe.Pointer(dst), off)) = atomic.LoadPointer((*unsafe.Pointer)(unsafe.Add(cell, off)))
		return
	}
	*(*uintptr)(unsafe.Add(unsafe.Pointer(dst), off)) = atomic.LoadUintptr((*uintptr)(unsafe.Add(cell, off)))
}

func loadCellWords(dst, cell unsafe.Pointer, size uintptr, pointerBits uint64) {
	for off := uintptr(0); off < size; off, pointerBits = off+typedWideWordBytes, pointerBits>>1 {
		if pointerBits&1 != 0 {
			*(*unsafe.Pointer)(unsafe.Add(dst, off)) = atomic.LoadPointer((*unsafe.Pointer)(unsafe.Add(cell, off)))
		} else {
			*(*uintptr)(unsafe.Add(dst, off)) = atomic.LoadUintptr((*uintptr)(unsafe.Add(cell, off)))
		}
	}
}

func (m *TypedMap[K, V]) copyCellIn(cell unsafe.Pointer, val *V) {
	if wordShaped(val) {
		m.storeWords(cell, unsafe.Pointer(val), unsafe.Sizeof(*val))
		return
	}
	img := typedWideCell[V]{v: *val}
	m.storeWords(cell, unsafe.Pointer(&img), unsafe.Sizeof(img))
}

func (m *TypedMap[K, V]) storeWords(cell, src unsafe.Pointer, size uintptr) {
	if pointerBits := m.wideLayout.pointerBits; pointerBits != 0 {
		storeMaskedWords(cell, src, size, pointerBits)
		return
	}
	for off := uintptr(0); off < size; off += typedWideWordBytes {
		storeChangedWord(cell, src, off)
	}
}

func storeChangedWord(cell, src unsafe.Pointer, off uintptr) {
	word := (*uintptr)(unsafe.Add(cell, off))
	if next := *(*uintptr)(unsafe.Add(src, off)); *word != next {
		atomic.StoreUintptr(word, next)
	}
}

func storeMaskedWords(cell, src unsafe.Pointer, size uintptr, pointerBits uint64) {
	for off := uintptr(0); off < size; off, pointerBits = off+typedWideWordBytes, pointerBits>>1 {
		if pointerBits&1 == 0 {
			storeChangedWord(cell, src, off)
		} else if slot, next := (*unsafe.Pointer)(unsafe.Add(cell, off)), *(*unsafe.Pointer)(unsafe.Add(src, off)); *slot != next {
			atomic.StorePointer(slot, next)
		}
	}
}

func copyCellWords(dst, src unsafe.Pointer, size uintptr, mask []uint64) {
	for off := uintptr(0); off < size; off += typedWideWordBytes {
		if mask != nil && isPointerWord(mask, off/typedWideWordBytes) {
			slot, next := (*unsafe.Pointer)(unsafe.Add(dst, off)), atomic.LoadPointer((*unsafe.Pointer)(unsafe.Add(src, off)))
			if atomic.LoadPointer(slot) != next {
				atomic.StorePointer(slot, next)
			}
		} else if word, next := (*uintptr)(unsafe.Add(dst, off)), atomic.LoadUintptr((*uintptr)(unsafe.Add(src, off))); atomic.LoadUintptr(word) != next {
			atomic.StoreUintptr(word, next)
		}
	}
}

func (m *TypedMap[K, V]) dropCellPointers(cell unsafe.Pointer) {
	for word := m.wideLayout.pointerBits; word != 0; word &= word - 1 {
		off := uintptr(bits.TrailingZeros64(word)) * typedWideWordBytes
		if slot := (*unsafe.Pointer)(unsafe.Add(cell, off)); atomic.LoadPointer(slot) != nil {
			atomic.StorePointer(slot, nil)
		}
	}
}

func (m *TypedMap[K, V]) dropEntryPointers(e *typedEntry[K]) {
	if m.wideLayout.pointerWords != nil {
		m.dropCellPointers(m.inlineCell(e))
		if m.wideDual() {
			m.dropCellPointers(m.liveCell(e, typedWideGenStep))
		}
	}
}

func (m *TypedMap[K, V]) initWideCell(e *typedEntry[K], val *V) {
	*(*uint64)(unsafe.Pointer(&e.val)) = 0
	if m.wideBoxed() {
		*m.boxCell(e) = newValueBox(val)
		return
	}
	*(*V)(m.inlineCell(e)) = *val
}

func (m *TypedMap[K, V]) wideReadInto(e *typedEntry[K], dst *V) uint64 {
	if m.wideBoxed() {
		return m.boxReadInto(e, dst)
	}
	var img typedWideCell[V]
	target := wideCopyTarget(dst, &img)
	for {
		state := e.val.Load()
		if !wideLive(state) {
			var zero V
			*dst = zero
			return state
		}
		cell := m.liveCell(e, state)
		if !m.wideDual() && wideParked(state) {
			cell = m.spareCell(state)
		}
		pointerBits := m.wideLayout.pointerBits
		if !img.unrolled() {
			loadCellWords(unsafe.Pointer(target), cell, unsafe.Sizeof(img), pointerBits)
		} else {
			loadWideWord(target, cell, 0, pointerBits)
			loadWideWord(target, cell, 1, pointerBits)
			loadWideWord(target, cell, 2, pointerBits)
			loadWideWord(target, cell, 3, pointerBits)
			loadWideWord(target, cell, 4, pointerBits)
			loadWideWord(target, cell, 5, pointerBits)
			loadWideWord(target, cell, 6, pointerBits)
			loadWideWord(target, cell, 7, pointerBits)
		}
		if reload := e.val.Load(); reload == state || (m.wideDual() && reload^state <= typedWideBusyBit) {
			finishWideCopy(dst, &img)
			return state
		}
	}
}

func (c *typedWideCell[V]) unrolled() bool {
	return unsafe.Sizeof(*c) <= typedWideUnrolledWords*typedWideWordBytes
}

func wideSettled(state uint64) bool {
	return state&typedWideParkedBit == 0 && wideLive(state)
}

func (m *TypedMap[K, V]) wideRead(e *typedEntry[K]) (V, uint64) {
	var v V
	state := m.wideReadInto(e, &v)
	return v, state
}

func (m *TypedMap[K, V]) wideObserve(e *typedEntry[K]) (V, typedWideToken, bool) {
	if m.wideBoxed() {
		return m.boxObserve(e)
	}
	var v V
	for spins := 0; ; spins++ {
		state := m.wideReadInto(e, &v)
		if !wideLive(state) {
			return v, typedWideToken{state: state}, false
		}
		if !wideBusy(state) {
			return v, typedWideToken{state: state}, true
		}
		typedWideBackoff(spins)
	}
}

func (m *TypedMap[K, V]) ownedValue(e *typedEntry[K], state uint64) V {
	return *(*V)(m.liveCell(e, state))
}

func (m *TypedMap[K, V]) cellSource(val *V, img *typedWideCell[V]) unsafe.Pointer {
	if wordShaped(val) {
		return unsafe.Pointer(val)
	}
	img.v = *val
	return unsafe.Pointer(img)
}

func (m *TypedMap[K, V]) changedWords(inline, src unsafe.Pointer) (changed uint64, many bool) {
	for word := uintptr(0); word*typedWideWordBytes < m.wideLayout.cellBytes; word++ {
		off := word * typedWideWordBytes
		if atomic.LoadUintptr((*uintptr)(unsafe.Add(inline, off))) != *(*uintptr)(unsafe.Add(src, off)) {
			if changed != 0 {
				return changed, true
			}
			changed = 1 << word
		}
	}
	return changed, false
}

func (m *TypedMap[K, V]) writeChangedWords(inline, src unsafe.Pointer, changed uint64) {
	for ; changed != 0; changed &= changed - 1 {
		word := uintptr(bits.TrailingZeros64(changed))
		off := word * typedWideWordBytes
		if mask := m.wideLayout.pointerWords; mask != nil && isPointerWord(mask, word) {
			atomic.StorePointer((*unsafe.Pointer)(unsafe.Add(inline, off)), *(*unsafe.Pointer)(unsafe.Add(src, off)))
		} else {
			atomic.StoreUintptr((*uintptr)(unsafe.Add(inline, off)), *(*uintptr)(unsafe.Add(src, off)))
		}
	}
}

func (m *TypedMap[K, V]) dualReplace(e *typedEntry[K], state uint64, val, prev *V) bool {
	if !e.val.CompareAndSwap(state, state|typedWideBusyBit) {
		return false
	}
	if prev != nil {
		*prev = m.ownedValue(e, state)
	}
	next := nextWideGen(state)
	m.copyCellIn(m.liveCell(e, next), val)
	if m.wideLayout.pointerWords != nil {
		e.val.Store(next | typedWideBusyBit)
		m.dropCellPointers(m.liveCell(e, state))
	}
	e.val.Store(next)
	return true
}

func (m *TypedMap[K, V]) wideReplace(e *typedEntry[K], state uint64, val, prev *V, claimFirst bool) bool {
	if m.wideDual() {
		return m.dualReplace(e, state, val, prev)
	}
	var img typedWideCell[V]
	inline, src := m.inlineCell(e), m.cellSource(val, &img)
	if claimFirst && !e.val.CompareAndSwap(state, state|typedWideBusyBit) {
		return false
	}
	changed, many := m.changedWords(inline, src)
	switch {
	case many:
		return m.parkAndWrite(e, state, inline, val, prev, claimFirst)
	case changed == 0 && !claimFirst:
		if !e.val.CompareAndSwap(state, nextWideGen(state)) {
			return false
		}
		if prev != nil {
			*prev = *val
		}
		return true
	case !claimFirst && !e.val.CompareAndSwap(state, state|typedWideBusyBit):
		return false
	}
	if prev != nil {
		*prev = m.ownedValue(e, state)
	}
	m.writeChangedWords(inline, src, changed)
	e.val.Store(nextWideGen(state))
	return true
}

func (m *TypedMap[K, V]) parkAndWrite(e *typedEntry[K], state uint64, inline unsafe.Pointer, val, prev *V, claimed bool) bool {
	spare, index := m.acquireSpare()
	held := unsafe.Pointer(&spare.cell)
	copyCellWords(held, inline, m.wideLayout.cellBytes, m.wideLayout.pointerWords)
	replaced := true
	if claimed {
		e.val.Store(parkedWideState(state, index))
	} else {
		replaced = e.val.CompareAndSwap(state, parkedWideState(state, index))
	}
	if replaced {
		if prev != nil {
			*prev = m.ownedValue(e, state)
		}
		m.copyCellIn(inline, val)
		e.val.Store(nextWideGen(state))
	}
	m.dropCellPointers(held)
	m.releaseSpare(index)
	return replaced
}

func (m *TypedMap[K, V]) wideReplaceLive(e *typedEntry[K], val, prev *V, timed bool) bool {
	for spins := 0; ; spins++ {
		state := e.val.Load()
		switch {
		case !wideLive(state) || (timed && !m.permanent(e)):
			return false
		case wideBusy(state):
			typedWideBackoff(spins)
		case m.wideReplace(e, state, val, prev, spins > 0):
			m.touch(e)
			return true
		}
	}
}

func (m *TypedMap[K, V]) wideCommit(e *typedEntry[K], token typedWideToken, val V) bool {
	return m.wideCommitAt(e, token, val, false)
}

func (m *TypedMap[K, V]) wideCommitAt(e *typedEntry[K], token typedWideToken, val V, claimFirst bool) bool {
	if m.wideBoxed() {
		return m.boxCommit(e, token, &val)
	}
	return m.wideReplace(e, token.state, &val, nil, claimFirst)
}

func (m *TypedMap[K, V]) wideStore(e *typedEntry[K], val *V, timed bool) bool {
	if m.wideBoxed() {
		return m.boxReplace(e, val, timed) != nil
	}
	return m.wideReplaceLive(e, val, nil, timed)
}

func (m *TypedMap[K, V]) wideSwap(e *typedEntry[K], val V, timed bool) (V, bool) {
	if m.wideBoxed() {
		return m.boxSwap(e, &val, timed)
	}
	var prev V
	if !m.wideReplaceLive(e, &val, &prev, timed) {
		var zero V
		return zero, false
	}
	return prev, true
}

func (m *TypedMap[K, V]) wideSealAt(e *typedEntry[K], token typedWideToken) bool {
	if m.wideBoxed() {
		return m.boxSealAt(e, token)
	}
	if !e.val.CompareAndSwap(token.state, token.state|typedWideSealedBit) {
		return false
	}
	m.dropEntryPointers(e)
	return true
}

func (m *TypedMap[K, V]) wideSeal(e *typedEntry[K], prev *V) {
	for spins := 0; ; spins++ {
		state := e.val.Load()
		switch {
		case state == typedMetaBits:
			if e.val.CompareAndSwap(state, typedWideSealedBit) {
				return
			}
		case !wideLive(state):
			return
		case m.wideBoxed():
			m.boxSeal(e, prev)
			return
		case wideBusy(state):
			typedWideBackoff(spins)
		case e.val.CompareAndSwap(state, state|typedWideSealedBit):
			if prev != nil {
				*prev = m.ownedValue(e, state)
			}
			m.dropEntryPointers(e)
			return
		}
	}
}

func (m *TypedMap[K, V]) wideUnseal(e *typedEntry[K], val V) {
	if m.wideBoxed() {
		atomic.StorePointer(m.boxCell(e), newValueBox(&val))
		e.val.Store(typedBoxLiveState)
		return
	}
	next := nextWideGen(e.val.Load() &^ typedWideSealedBit)
	m.copyCellIn(m.liveCell(e, next), &val)
	e.val.Store(next)
}

func (m *TypedMap[K, V]) boxCell(e *typedEntry[K]) *unsafe.Pointer {
	return (*unsafe.Pointer)(unsafe.Add(unsafe.Pointer(e), m.wideLayout.cellOff))
}

func newValueBox[V any](val *V) unsafe.Pointer {
	box := new(V)
	*box = *val
	return unsafe.Pointer(box)
}

func (m *TypedMap[K, V]) liveBox(e *typedEntry[K]) unsafe.Pointer {
	if !wideLive(e.val.Load()) {
		return nil
	}
	return atomic.LoadPointer(m.boxCell(e))
}

func (m *TypedMap[K, V]) boxReadInto(e *typedEntry[K], dst *V) uint64 {
	state := e.val.Load()
	if wideLive(state) {
		if box := atomic.LoadPointer(m.boxCell(e)); box != nil {
			*dst = *(*V)(box)
			return state
		}
		state = typedWideSealedBit
	}
	var zero V
	*dst = zero
	return state
}

func (m *TypedMap[K, V]) boxObserve(e *typedEntry[K]) (V, typedWideToken, bool) {
	var zero V
	state := e.val.Load()
	if !wideLive(state) {
		return zero, typedWideToken{state: state}, false
	}
	box := atomic.LoadPointer(m.boxCell(e))
	if box == nil {
		return zero, typedWideToken{state: typedWideSealedBit}, false
	}
	return *(*V)(box), typedWideToken{state: state, box: box}, true
}

func (m *TypedMap[K, V]) boxCommit(e *typedEntry[K], token typedWideToken, val *V) bool {
	return token.box != nil && atomic.CompareAndSwapPointer(m.boxCell(e), token.box, newValueBox(val))
}

func (m *TypedMap[K, V]) boxReplace(e *typedEntry[K], val *V, timed bool) unsafe.Pointer {
	if !wideLive(e.val.Load()) {
		return nil
	}
	cell, next := m.boxCell(e), newValueBox(val)
	for {
		box := atomic.LoadPointer(cell)
		if box == nil || (timed && !m.permanent(e)) {
			return nil
		}
		if atomic.CompareAndSwapPointer(cell, box, next) {
			m.touch(e)
			return box
		}
	}
}

func (m *TypedMap[K, V]) boxSwap(e *typedEntry[K], val *V, timed bool) (V, bool) {
	if prev := m.boxReplace(e, val, timed); prev != nil {
		return *(*V)(prev), true
	}
	var zero V
	return zero, false
}

func (m *TypedMap[K, V]) boxSealAt(e *typedEntry[K], token typedWideToken) bool {
	if token.box == nil || !atomic.CompareAndSwapPointer(m.boxCell(e), token.box, nil) {
		return false
	}
	e.val.Store(typedWideSealedBit)
	return true
}

func (m *TypedMap[K, V]) boxSeal(e *typedEntry[K], prev *V) {
	box := atomic.SwapPointer(m.boxCell(e), nil)
	e.val.Store(typedWideSealedBit)
	if box != nil && prev != nil {
		*prev = *(*V)(box)
	}
}

func (m *TypedMap[K, V]) wideCompareAndSwap(e *typedEntry[K], old, new V) bool {
	for {
		current, token, live := m.wideObserve(e)
		if !live || !m.valuesEqual(current, old) {
			return false
		}
		if m.wideCommit(e, token, new) {
			return true
		}
	}
}

func (m *TypedMap[K, V]) wideSealIf(e *typedEntry[K], old V) bool {
	for {
		current, token, live := m.wideObserve(e)
		if !live || !m.valuesEqual(current, old) {
			return false
		}
		if m.wideSealAt(e, token) {
			return true
		}
	}
}

func (m *TypedMap[K, V]) wideComputeFast(e *typedEntry[K], fn func(oldValue V, loaded bool) (newValue V, op ComputeOp), timed bool, step *computeStep[V]) (V, bool, bool) {
	for attempt := 0; attempt < computeFastAttempts; attempt++ {
		old, token, live := m.wideObserve(e)
		if !live || (timed && !m.permanent(e)) {
			break
		}
		newValue, op := fn(old, true)
		if op == CancelOp {
			return old, true, true
		}
		if op != UpdateOp {
			step.record(old, token, newValue, op)
			break
		}
		if m.wideCommitAt(e, token, newValue, attempt > 0) {
			m.touch(e)
			return newValue, true, true
		}
	}
	var zero V
	return zero, false, false
}

func (m *TypedMap[K, V]) wideTryCompareAndSwap(e *typedEntry[K], old, new V, timed bool) (swapped, decided bool) {
	for {
		current, token, live := m.wideObserve(e)
		if !live || (timed && !m.permanent(e)) {
			return false, false
		}
		if !m.valuesEqual(current, old) {
			return false, true
		}
		if m.wideCommit(e, token, new) {
			m.touch(e)
			return true, true
		}
	}
}

func (m *TypedMap[K, V]) observeCell(e *typedEntry[K]) (V, typedWideToken, bool) {
	if m.isIface() {
		v, live := m.ifaceLoad(e)
		return v, typedWideToken{}, live
	}
	if m.isWide() {
		return m.wideObserve(e)
	}
	v, live := m.loadCell(e)
	return v, typedWideToken{}, live
}

func (m *TypedMap[K, V]) casCellAt(e *typedEntry[K], old V, token typedWideToken, new V) bool {
	if m.isWide() && !m.isIface() {
		return m.wideCommit(e, token, new)
	}
	return m.casWord(e, old, new)
}

func (m *TypedMap[K, V]) sealCellAt(e *typedEntry[K], old V, token typedWideToken) bool {
	if m.isWide() && !m.isIface() {
		return m.wideSealAt(e, token)
	}
	return m.sealWordIf(e, old)
}

func (m *TypedMap[K, V]) retireAt(s *typedShard, t typedTable, pos uint64, e *typedEntry[K], old V, token typedWideToken) bool {
	if t.flat() {
		return e.val.CompareAndSwap(toBits(old), typedDeadBits) && m.retired(s, t, pos)
	}
	return m.sealCellAt(e, old, token) && m.retired(s, t, pos)
}

func (m *TypedMap[K, V]) prefetchBoxes(t typedTable, group uint64) {
	var zero V
	for full := t.ctrl(group).Load() & typedCtrlHigh; full != 0; full &= full - 1 {
		e := (*typedEntry[K])(atomic.LoadPointer(t.slot(typedSlotPos(group, full))))
		if e == nil || !wideLive(e.val.Load()) {
			continue
		}
		if box := atomic.LoadPointer(m.boxCell(e)); box != nil {
			prefetchSpan(box, unsafe.Sizeof(zero))
		}
	}
}

func (m *TypedMap[K, V]) sealTableLocked(t typedTable) {
	t.visitEntries(func(p unsafe.Pointer) {
		m.wideSeal((*typedEntry[K])(p), nil)
	})
}
