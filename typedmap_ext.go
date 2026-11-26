package alosmap

import (
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

type typedMeta struct {
	expireAt   atomic.Int64
	hits       atomic.Int64
	bits       uint64
	ptr        unsafe.Pointer
	hitLimited bool
	expiring   bool
	precloned  bool
	boxed      bool
	tracked    int64
}

type typedBoxedMeta[V any] struct {
	meta typedMeta
	val  V
}

type typedHitClaim struct {
	md     *typedMeta
	budget int64
}

const typedHitsClaimed int64 = math.MinInt64 / 2

func (m *TypedMap[K, V]) newTypedMeta(opt EntryOptions) *typedMeta {
	if opt.TTL <= 0 && opt.Hits <= 0 {
		return nil
	}
	md := m.allocTypedMeta()
	deadline := typedNever
	if opt.TTL > 0 {
		now := m.exactNow()
		deadline = m.deadlineFrom(now, opt.TTL)
		md.expiring = !m.deadlineSaturates(now, opt.TTL)
	}
	presetInt64(&md.expireAt, deadline)
	if opt.Hits > 0 {
		md.hitLimited = true
		presetInt64(&md.hits, opt.Hits)
	}
	return md
}

func (m *TypedMap[K, V]) allocTypedMeta() *typedMeta {
	if m.isIface() {
		boxed := new(typedBoxedMeta[V])
		boxed.meta.boxed = true
		return &boxed.meta
	}
	return new(typedMeta)
}

func (m *TypedMap[K, V]) metaBox(md *typedMeta, val *V) unsafe.Pointer {
	if m.isIface() && md.boxed {
		slot := &(*typedBoxedMeta[V])(unsafe.Pointer(md)).val
		*slot = *val
		return unsafe.Pointer(slot)
	}
	return newValueBox(val)
}

func presetInt64(cell *atomic.Int64, value int64) {
	*(*int64)(unsafe.Pointer(cell)) = value
}

func (md *typedMeta) lapsed(now int64) bool {
	if !md.expiring {
		return false
	}
	deadline := md.expireAt.Load()
	if deadline > now {
		return false
	}
	claimDeadline(&md.expireAt, deadline)
	return true
}

func (m *TypedMap[K, V]) claimLocked(e *typedEntry[K]) (V, typedHitClaim, bool) {
	md := e.metaCell().Load()
	v := m.metaValue(md)
	if md.lapsed(m.now()) {
		return v, typedHitClaim{}, false
	}
	if !md.hitLimited {
		return v, typedHitClaim{}, true
	}
	for {
		budget := md.hits.Load()
		if budget <= 0 {
			return v, typedHitClaim{}, false
		}
		if md.hits.CompareAndSwap(budget, typedHitsClaimed) {
			return v, typedHitClaim{md: md, budget: budget}, true
		}
	}
}

func (m *TypedMap[K, V]) claimMatchingLocked(e *typedEntry[K], old V) bool {
	if !m.sameValue(m.metaValue(e.metaCell().Load()), old) {
		return false
	}
	_, _, live := m.claimLocked(e)
	return live
}

func (c typedHitClaim) release() {
	if c.md != nil {
		c.md.hits.Store(c.budget)
	}
}

// TypedPair is a single key/value pair returned by Snapshot.
type TypedPair[K comparable, V any] struct {
	Key   K
	Value V
}

// TypedStats is a point-in-time view of a TypedMap's occupancy.
type TypedStats struct {
	Shards       int
	SlotCapacity int
	LiveEntries  int64
	UsedSlots    int64
	Tombstones   int64
	LoadFactor   float64
	Evictions    int64
}

// Get returns the value stored for key and true, or the zero V and false when the
// key is absent or expired. Like Load, Get consumes one hit on a hit-limited entry.
func (m *TypedMap[K, V]) Get(key K) (V, bool) {
	return m.lookup(key, true)
}

// Has reports whether key is present and still live, without consuming a hit.
func (m *TypedMap[K, V]) Has(key K) bool {
	_, live := m.lookup(key, false)
	return live
}

// Peek returns the value for key and true without consuming a hit, or the zero V
// and false when the key is absent or expired.
func (m *TypedMap[K, V]) Peek(key K) (V, bool) {
	return m.lookup(key, false)
}

// StoreWithTTL sets key to val with a time-to-live; the entry becomes invisible
// once the TTL elapses. A ttl of zero or less stores a non-expiring entry.
func (m *TypedMap[K, V]) StoreWithTTL(key K, val V, ttl time.Duration) {
	m.StoreWithOptions(key, val, EntryOptions{TTL: ttl})
}

// StoreWithHits sets key to val with a read budget; each Load or Get consumes one
// hit and the entry disappears once the budget is exhausted. A hits of zero or less
// stores an entry with an unlimited budget.
func (m *TypedMap[K, V]) StoreWithHits(key K, val V, hits int64) {
	m.StoreWithOptions(key, val, EntryOptions{Hits: hits})
}

// StoreWithTTLAndHits sets key to val with both a TTL and a read budget; whichever
// limit is reached first removes the entry.
func (m *TypedMap[K, V]) StoreWithTTLAndHits(key K, val V, ttl time.Duration, hits int64) {
	m.StoreWithOptions(key, val, EntryOptions{TTL: ttl, Hits: hits})
}

// StoreWithOptions sets key to val applying the supplied EntryOptions (TTL, Hits).
func (m *TypedMap[K, V]) StoreWithOptions(key K, val V, opt EntryOptions) {
	if m.isIface() && m.iface.cloneValue != nil {
		m.storeCloned(key, val, opt)
		return
	}
	switch {
	case opt.Hits > 0:
		m.putMeta(key, val, m.newTypedMeta(opt))
	case opt.TTL > 0:
		m.storeTTL(key, val, opt.TTL)
	default:
		m.Store(key, val)
	}
}

// SetWithTTLAndHits is an alias for StoreWithTTLAndHits.
func (m *TypedMap[K, V]) SetWithTTLAndHits(key K, val V, ttl time.Duration, hits int64) {
	m.StoreWithTTLAndHits(key, val, ttl, hits)
}

func (m *TypedMap[K, V]) putMeta(key K, val V, md *typedMeta) {
	if md == nil {
		m.Store(key, val)
		return
	}
	m.maybeStartCleaner()
	_, h, _ := m.seek(key)
	m.storeLocked(h, key, &val, md, typedNever, typedNowUnread, typedNowUnread)
}

func (m *TypedMap[K, V]) storeCloned(key K, val V, opt EntryOptions) {
	m.prepareOptions(opt)
	md, deadline := m.optionLimits(opt)
	md = m.precloned(&val, md, deadline)
	m.storeLocked(m.hash(key), key, &val, md, deadline, typedNowUnread, typedNowUnread)
}

// LoadOrStore returns the existing value for key and true if present and live,
// otherwise stores val and returns val with false. Like Peek, it does not consume
// a hit when it returns an existing hit-limited entry.
func (m *TypedMap[K, V]) LoadOrStore(key K, val V) (V, bool) {
	return m.loadOrStoreWith(key, val, EntryOptions{})
}

// LoadOrStoreWithOptions is LoadOrStore that applies opt to a newly stored entry.
func (m *TypedMap[K, V]) LoadOrStoreWithOptions(key K, val V, opt EntryOptions) (V, bool) {
	m.prepareOptions(opt)
	return m.loadOrStoreWith(key, val, opt)
}

func (m *TypedMap[K, V]) prepareOptions(opt EntryOptions) {
	if opt.Hits <= 0 && opt.TTL <= 0 {
		return
	}
	if opt.Hits <= 0 {
		m.ensureTimed()
	}
	m.maybeStartCleaner()
}

func (m *TypedMap[K, V]) optionLimits(opt EntryOptions) (*typedMeta, int64) {
	switch {
	case opt.Hits > 0:
		return m.newTypedMeta(opt), typedNever
	case opt.TTL > 0:
		return nil, m.writeDeadline(opt.TTL)
	default:
		return nil, typedNever
	}
}

func (m *TypedMap[K, V]) loadOrStoreWith(key K, val V, opt EntryOptions) (V, bool) {
	e, h, _ := m.seek(key)
	if e != nil {
		if v, state := m.peekEntry(e); state == typedStateLive {
			return v, true
		}
	}
	md, deadline := m.optionLimits(opt)
	shardIndex := h & m.shardMask
	s := &m.shards[shardIndex]
	if !s.mu.TryLock() {
		s.lockContended()
	}
	t := m.roomLocked(s, shardIndex, m.needsEntry(val, md))
	e, idx := m.locate(t, h, key)
	if e == nil {
		m.insertLocked(s, t, idx, h, key, &val, md, deadline)
		s.mu.Unlock()
		return val, false
	}
	if v, state := m.readEntry(e, typedNowUnread, false); state == typedStateLive {
		s.mu.Unlock()
		return v, true
	}
	m.exchangeLocked(s, t, idx, e, val, md, deadline, typedNowUnread, typedNowUnread)
	s.mu.Unlock()
	return val, false
}

// Swap stores val for key and returns the previous value with true, or the zero V
// and false when the key was absent or expired.
func (m *TypedMap[K, V]) Swap(key K, val V) (V, bool) {
	if m.isIface() {
		return m.ifaceSwapKey(key, val)
	}
	e, h, _ := m.seek(key)
	if e != nil && !m.isMeta(e) {
		if prev, swapped := m.tryFastSwap(e, val, m.timed.Load()); swapped {
			return prev, true
		}
	}
	return m.swapLocked(h, key, val, nil, typedNever, typedNowUnread, typedNowUnread)
}

// SwapWithOptions is Swap that applies opt to the replacement value.
func (m *TypedMap[K, V]) SwapWithOptions(key K, val V, opt EntryOptions) (V, bool) {
	switch {
	case opt.Hits > 0:
		md := m.newTypedMeta(opt)
		if m.isIface() && m.iface.cloneValue != nil {
			md = m.precloned(&val, md, typedNever)
		}
		m.maybeStartCleaner()
		_, h, _ := m.seek(key)
		return m.swapLocked(h, key, val, md, typedNever, typedNowUnread, typedNowUnread)
	case opt.TTL <= 0:
		return m.Swap(key, val)
	}
	m.ensureTimed()
	m.maybeStartCleaner()
	e, h, slot := m.seek(key)
	seenDeadline := m.deadlineOf(e)
	deadline := m.writeDeadline(opt.TTL)
	now := m.now()
	if m.isIface() && m.iface.cloneValue != nil {
		return m.swapLocked(h, key, val, m.precloned(&val, nil, deadline), deadline, seenDeadline, now)
	}
	if prev, live, done := m.exchangeFound(e, h, slot, val, deadline, seenDeadline, now); done {
		if !live {
			var zero V
			return zero, false
		}
		return prev, true
	}
	return m.swapLocked(h, key, val, nil, deadline, seenDeadline, now)
}

func (m *TypedMap[K, V]) swapLocked(h uint64, key K, val V, md *typedMeta, deadline, seenDeadline, now int64) (V, bool) {
	shardIndex := h & m.shardMask
	s := &m.shards[shardIndex]
	if !s.mu.TryLock() {
		s.lockContended()
	}
	t := m.roomLocked(s, shardIndex, m.needsEntry(val, md))
	e, idx := m.locate(t, h, key)
	if e == nil {
		m.insertLocked(s, t, idx, h, key, &val, md, deadline)
		s.mu.Unlock()
		var zero V
		return zero, false
	}
	prev, live := m.exchangeLocked(s, t, idx, e, val, md, deadline, seenDeadline, now)
	s.mu.Unlock()
	if !live {
		var zero V
		return zero, false
	}
	return prev, true
}

type ComputeOp int

const (
	CancelOp ComputeOp = iota
	UpdateOp
	DeleteOp
)

const computeFastAttempts = 2

type computeStep[V any] struct {
	old      V
	token    typedWideToken
	newValue V
	op       ComputeOp
	ready    bool
}

func (step *computeStep[V]) record(old V, token typedWideToken, newValue V, op ComputeOp) {
	*step = computeStep[V]{old: old, token: token, newValue: newValue, op: op, ready: true}
}

func (m *TypedMap[K, V]) observedAgain(step *computeStep[V], old V, token typedWideToken) bool {
	switch {
	case !step.ready:
		return false
	case m.isIface():
		return ifaceType(step.old) == ifaceType(old) && ifaceData(step.old) == ifaceData(old)
	case m.isWide():
		return step.token == token
	case m.valPtr:
		return toPointerWord(step.old) == toPointerWord(old)
	default:
		return toBits(step.old) == toBits(old)
	}
}

type computeLimits struct {
	md       *typedMeta
	deadline int64
	keep     bool
}

var permanentCompute = computeLimits{deadline: typedNever}

// Compute atomically reads, transforms, and writes the value for key.
//
// fn receives the current live value and whether one was loaded, and returns the new
// value with UpdateOp to store it, DeleteOp to remove the key, or CancelOp to leave
// the map unchanged. A stored value has no TTL and no hit limit. fn may run more than
// once when other writers race on the same key, so it must be free of side effects.
// Compute returns the stored value and true after UpdateOp, the removed value and
// false after DeleteOp, and the current value and whether one was loaded after
// CancelOp.
//
// fn may run while the map holds an internal shard lock, so it must not read or
// write the same map; doing so can deadlock.
func (m *TypedMap[K, V]) Compute(key K, fn func(oldValue V, loaded bool) (newValue V, op ComputeOp)) (V, bool) {
	return m.compute(key, fn, permanentCompute, true)
}

// ComputeWithOptions is Compute that applies opt (TTL, Hits) to the value fn stores.
// With a zero opt it behaves exactly like Compute.
//
// fn may run while the map holds an internal shard lock, so it must not read or
// write the same map; doing so can deadlock.
func (m *TypedMap[K, V]) ComputeWithOptions(key K, fn func(oldValue V, loaded bool) (newValue V, op ComputeOp), opt EntryOptions) (V, bool) {
	if opt.TTL <= 0 && opt.Hits <= 0 {
		return m.compute(key, fn, permanentCompute, true)
	}
	m.prepareOptions(opt)
	md, deadline := m.optionLimits(opt)
	return m.compute(key, fn, computeLimits{md: md, deadline: deadline}, false)
}

// ComputeKeepTTL is Compute except that when fn updates a live entry, the entry keeps
// its remaining TTL and hit budget. A value stored for an absent or expired key has
// neither.
//
// fn may run while the map holds an internal shard lock, so it must not read or
// write the same map; doing so can deadlock.
func (m *TypedMap[K, V]) ComputeKeepTTL(key K, fn func(oldValue V, loaded bool) (newValue V, op ComputeOp)) (V, bool) {
	return m.compute(key, fn, computeLimits{deadline: typedNever, keep: true}, true)
}

func (m *TypedMap[K, V]) compute(key K, fn func(oldValue V, loaded bool) (newValue V, op ComputeOp), lim computeLimits, fast bool) (V, bool) {
	var step computeStep[V]
	found, h, _ := m.seek(key)
	if e := found; fast && e != nil && !m.isMeta(e) {
		timed := m.timed.Load()
		if m.isIface() {
			if result, ok, done := m.ifaceComputeFast(e, fn, timed, &step); done {
				return result, ok
			}
		} else if m.isWide() {
			if result, ok, done := m.wideComputeFast(e, fn, timed, &step); done {
				return result, ok
			}
		} else {
			for attempt := 0; attempt < computeFastAttempts; attempt++ {
				old, live := m.loadCell(e)
				if !live || (timed && !m.permanent(e)) {
					break
				}
				newValue, op := fn(old, true)
				if op == CancelOp {
					return old, true
				}
				if op != UpdateOp || m.isReservedLiteral(newValue) {
					step.record(old, typedWideToken{}, newValue, op)
					break
				}
				if m.casWord(e, old, newValue) {
					m.touch(e)
					return newValue, true
				}
			}
		}
	}

	shardIndex := h & m.shardMask
	s := &m.shards[shardIndex]
	if !s.mu.TryLock() {
		s.lockContended()
	}
	defer s.mu.Unlock()
	t := m.roomLocked(s, shardIndex, lim.md != nil)
	e, idx := m.locate(t, h, key)
	if e == nil {
		return m.computeAbsentLocked(s, t, idx, h, key, fn, lim)
	}
	if m.isMeta(e) {
		return m.computeMetaLocked(s, t, idx, e, fn, lim)
	}
	if s.timed && !m.permanent(e) {
		return m.computeTimedLocked(s, t, idx, e, fn, lim)
	}
	for {
		old, state, live := m.observeCell(e)
		if !live {
			return m.computeAbsentLocked(s, t, idx, h, key, fn, lim)
		}
		if !m.observedAgain(&step, old, state) {
			newValue, op := fn(old, true)
			step.record(old, state, newValue, op)
		}
		newValue, op := step.newValue, step.op
		switch op {
		case UpdateOp:
			md := m.metaFor(&newValue, lim.md, lim.deadline)
			switch {
			case m.isIface() && !m.ifaceFits(e, newValue):
				if m.sealCellAt(e, old, state) {
					m.replaceLocked(s, t, idx, e, newValue, md, lim.deadline)
					return newValue, true
				}
			case md == nil && lim.deadline == typedNever:
				if m.casCellAt(e, old, state, newValue) {
					m.touch(e)
					return newValue, true
				}
			case t.flat():
				t = m.promoteLocked(s, shardIndex, t)
				if e, idx = m.locate(t, h, key); e == nil {
					return m.computeAbsentLocked(s, t, idx, h, key, fn, lim)
				}
			case m.sealCellAt(e, old, state):
				m.replaceLocked(s, t, idx, e, newValue, md, lim.deadline)
				return newValue, true
			}
		case DeleteOp:
			if m.retireAt(s, t, idx, e, old, state) {
				return old, false
			}
		default:
			return old, true
		}
	}
}

func keptMeta(prev *typedMeta, claim typedHitClaim) *typedMeta {
	if !prev.hitLimited && !prev.expiring {
		return nil
	}
	next := &typedMeta{hitLimited: prev.hitLimited, expiring: prev.expiring}
	next.expireAt.Store(prev.expireAt.Load())
	if prev.hitLimited {
		next.hits.Store(claim.budget)
	}
	return next
}

func (m *TypedMap[K, V]) computeMetaLocked(s *typedShard, t typedTable, idx uint64, e *typedEntry[K], fn func(oldValue V, loaded bool) (newValue V, op ComputeOp), lim computeLimits) (V, bool) {
	prev := e.metaCell().Load()
	old, claim, loaded := m.claimLocked(e)
	if !loaded {
		var zero V
		old = zero
	}
	settled := false
	defer func() {
		if !settled {
			claim.release()
		}
	}()
	newValue, op := fn(old, loaded)
	switch op {
	case UpdateOp:
		settled = true
		m.touch(e)
		md, deadline := lim.md, lim.deadline
		if lim.keep && loaded {
			md = keptMeta(prev, claim)
		}
		m.exchangeMetaLocked(s, t, idx, e, newValue, m.metaFor(&newValue, md, deadline), deadline)
		return newValue, true
	case DeleteOp:
		settled = true
		m.sealCell(e)
		m.vacateLocked(s, t, idx)
		return old, false
	}
	return old, loaded
}

func (m *TypedMap[K, V]) computeTimedLocked(s *typedShard, t typedTable, idx uint64, e *typedEntry[K], fn func(oldValue V, loaded bool) (newValue V, op ComputeOp), lim computeLimits) (V, bool) {
	var zero V
	cell := m.deadlineCell(e)
	for {
		raw, state, _ := m.observeCell(e)
		cur := cell.Load()
		live := !m.expired(e, m.now())
		old := raw
		if !live {
			old = zero
		}
		newValue, op := fn(old, live)
		if op != UpdateOp && op != DeleteOp {
			return old, live
		}
		if !m.sealCellAt(e, raw, state) {
			continue
		}
		if live && (typedExpired(cur, m.now()) || !cell.CompareAndSwap(cur, typedNever)) {
			m.storeCell(e, raw)
			continue
		}
		if op == DeleteOp {
			m.vacateLocked(s, t, idx)
			return old, false
		}
		m.touch(e)
		if lim.keep && live {
			if md := m.metaFor(&newValue, nil, cur); m.isIface() && !m.ifaceFits(e, newValue) || md != nil {
				m.replaceLocked(s, t, idx, e, newValue, md, cur)
			} else {
				cell.Store(cur)
				m.storeCell(e, newValue)
			}
			return newValue, true
		}
		m.replaceLocked(s, t, idx, e, newValue, m.metaFor(&newValue, lim.md, lim.deadline), lim.deadline)
		return newValue, true
	}
}

func (m *TypedMap[K, V]) computeAbsentLocked(s *typedShard, t typedTable, idx, h uint64, key K, fn func(oldValue V, loaded bool) (newValue V, op ComputeOp), lim computeLimits) (V, bool) {
	var zero V
	newValue, op := fn(zero, false)
	if op != UpdateOp {
		return zero, false
	}
	if t.flat() && m.needsEntry(newValue, lim.md) {
		t = m.promoteLocked(s, h&m.shardMask, t)
		_, idx = m.locate(t, h, key)
	}
	m.insertLocked(s, t, idx, h, key, &newValue, lim.md, lim.deadline)
	return newValue, true
}

// CompareAndSwap atomically replaces old with new for key, returning true on
// success. It fails if the key is absent, expired, or its current value differs.
func (m *TypedMap[K, V]) CompareAndSwap(key K, old, new V) bool {
	m.requireComparable()
	return m.compareAndSwap(key, old, new)
}

func (m *TypedMap[K, V]) compareAndSwap(key K, old, new V) bool {
	e, h, _ := m.seek(key)
	if e == nil {
		return false
	}
	timed := m.timed.Load()
	if m.isIface() {
		if swapped, decided := m.ifaceTryCompareAndSwap(e, old, new, timed); decided {
			return swapped
		}
		return m.compareAndSwapLocked(h, key, old, new, nil, typedNever)
	}
	switch {
	case m.isWide():
		if swapped, decided := m.wideTryCompareAndSwap(e, old, new, timed); decided {
			return swapped
		}
	case !m.isReservedLiteral(old) && !m.isReservedLiteral(new):
		for {
			if _, live := m.loadCell(e); !live || (timed && !m.permanent(e)) {
				break
			}
			if m.casCell(e, old, new) {
				m.touch(e)
				return true
			}
			if current, live := m.loadCell(e); live && !m.sameValue(current, old) {
				return false
			}
		}
	}
	return m.compareAndSwapLocked(h, key, old, new, nil, typedNever)
}

// CompareAndSwapWithOptions is CompareAndSwap that applies opt to new on success.
func (m *TypedMap[K, V]) CompareAndSwapWithOptions(key K, old, new V, opt EntryOptions) bool {
	m.requireComparable()
	return m.compareAndSwapWithOptions(key, old, new, opt)
}

func (m *TypedMap[K, V]) compareAndSwapWithOptions(key K, old, new V, opt EntryOptions) bool {
	m.prepareOptions(opt)
	md, deadline := m.optionLimits(opt)
	_, h, _ := m.seek(key)
	return m.compareAndSwapLocked(h, key, old, new, md, deadline)
}

func (m *TypedMap[K, V]) compareAndSwapLocked(h uint64, key K, old, new V, md *typedMeta, deadline int64) bool {
	shardIndex := h & m.shardMask
	s := &m.shards[shardIndex]
	if !s.mu.TryLock() {
		s.lockContended()
	}
	defer s.mu.Unlock()
	t := m.tableAt(shardIndex)
	if t.flat() && m.needsEntry(new, md) {
		t = m.promoteLocked(s, shardIndex, t)
	}
	e, idx := m.locate(t, h, key)
	swapped := false
	switch {
	case e == nil:
	case m.isMeta(e):
		if m.claimMatchingLocked(e, old) {
			m.exchangeMetaLocked(s, t, idx, e, new, m.metaFor(&new, md, deadline), deadline)
			swapped = true
		}
	case m.isReservedLiteral(old):
	case s.timed:
		swapped = m.compareAndSwapTimedLocked(s, t, idx, e, old, new, md, deadline)
	case m.isIface() && !m.ifaceFits(e, new):
		if next := m.metaFor(&new, md, deadline); m.sealCellIf(e, old) {
			m.replaceLocked(s, t, idx, e, new, next, deadline)
			swapped = true
		}
	default:
		if next := m.metaFor(&new, md, deadline); next == nil {
			swapped = m.casCell(e, old, new)
		} else if m.sealCellIf(e, old) {
			m.replaceLocked(s, t, idx, e, new, next, deadline)
			swapped = true
		}
	}
	if swapped {
		m.touch(e)
	}
	return swapped
}

func (m *TypedMap[K, V]) compareAndSwapTimedLocked(s *typedShard, t typedTable, idx uint64, e *typedEntry[K], old, new V, md *typedMeta, deadline int64) bool {
	md = m.metaFor(&new, md, deadline)
	if m.permanent(e) {
		if (!m.isIface() || m.ifaceFits(e, new)) && md == nil && deadline == typedNever {
			return m.casCell(e, old, new)
		}
		if !m.sealCellIf(e, old) {
			return false
		}
		m.replaceLocked(s, t, idx, e, new, md, deadline)
		return true
	}
	if !m.sealCellIf(e, old) {
		return false
	}
	cell := m.deadlineCell(e)
	for {
		cur := cell.Load()
		if typedExpired(cur, m.now()) {
			if !claimDeadline(cell, cur) {
				continue
			}
			m.vacateLocked(s, t, idx)
			return false
		}
		if !cell.CompareAndSwap(cur, deadline) {
			continue
		}
		if (!m.isIface() || m.ifaceFits(e, new)) && md == nil && deadline >= cur {
			m.storeCell(e, new)
			return true
		}
		m.replaceLocked(s, t, idx, e, new, md, deadline)
		return true
	}
}

// CompareAndDelete removes key only if its current value equals old, returning true
// on success.
func (m *TypedMap[K, V]) CompareAndDelete(key K, old V) bool {
	m.requireComparable()
	return m.compareAndDelete(key, old)
}

func (m *TypedMap[K, V]) compareAndDelete(key K, old V) bool {
	found, h, _ := m.seek(key)
	if found == nil {
		return false
	}
	shardIndex := h & m.shardMask
	s := &m.shards[shardIndex]
	if !s.mu.TryLock() {
		s.lockContended()
	}
	defer s.mu.Unlock()
	t := m.tableAt(shardIndex)
	e, idx := m.locate(t, h, key)
	deleted := false
	switch {
	case e == nil:
	case m.isMeta(e):
		if m.claimMatchingLocked(e, old) {
			m.sealCell(e)
			m.vacateLocked(s, t, idx)
			deleted = true
		}
	case m.isReservedLiteral(old):
	case s.timed:
		if m.sealCellIf(e, old) {
			deleted = !typedExpired(m.retiredDeadline(e), m.now())
			m.vacateLocked(s, t, idx)
		}
	case m.isIface() && !t.flat():
		deleted = m.ifaceRemoveMatchingLocked(s, t, idx, h, e, old)
	default:
		deleted = m.retireIf(s, t, idx, e, old)
	}
	return deleted
}

// Snapshot copies the live key/value pairs into a slice by ranging over the map.
// It is not atomic: under concurrent writes it is eventually consistent, like Range.
func (m *TypedMap[K, V]) Snapshot() []TypedPair[K, V] {
	out := make([]TypedPair[K, V], 0, m.Len())
	m.Range(func(key K, value V) bool {
		out = append(out, TypedPair[K, V]{Key: key, Value: value})
		return true
	})
	return out
}

// RangePar visits every live pair using up to GOMAXPROCS goroutines that share the
// shards between them, stopping early if visitor returns false. visitor must be
// safe for concurrent use. After a call returns false, every other worker makes
// at most one more call, the one it had already begun.
//
// The visitor runs on worker goroutines, so a panic in it cannot be recovered by
// the caller and crashes the program.
func (m *TypedMap[K, V]) RangePar(visitor func(key K, value V) bool) {
	now := m.now()
	var stop atomic.Bool
	var claimed atomic.Uint64
	var wg sync.WaitGroup
	guarded := func(key K, value V) bool {
		if stop.Load() {
			return false
		}
		if !visitor(key, value) {
			stop.Store(true)
			return false
		}
		return true
	}
	shards := uint64(len(m.shards))
	worker := func() {
		defer wg.Done()
		for shardIndex := claimed.Add(1) - 1; shardIndex < shards && !stop.Load(); shardIndex = claimed.Add(1) - 1 {
			m.scanShard(shardIndex, now, guarded)
		}
	}
	workers := min(runtime.GOMAXPROCS(0), len(m.shards))
	wg.Add(workers)
	for range workers {
		go worker()
	}
	wg.Wait()
}

// Clear removes every entry, leaving an empty map.
func (m *TypedMap[K, V]) Clear() {
	for i := range m.shards {
		shardIndex := uint64(i)
		s := &m.shards[i]
		if !s.mu.TryLock() {
			s.lockContended()
		}
		m.resetLocked(s, shardIndex)
		if m.isIface() {
			m.resetTrackedLocked(s)
		}
		s.dropSlab()
		s.meta = false
		s.minDeadline.Store(typedNever)
		s.mu.Unlock()
	}
}

// CleanupNow removes expired and hit-exhausted entries and shrinks oversized
// tables. The background cleaner calls it on its interval, backing off while
// passes find nothing to reclaim; call it directly to reclaim space sooner. Expiry
// is judged against the exact clock rather than the cached one reads use, so every
// entry whose TTL had elapsed when the pass started is removed.
func (m *TypedMap[K, V]) CleanupNow() {
	m.cleanupPass()
}

func (m *TypedMap[K, V]) cleanupPass() bool {
	now := m.exactNow()
	reclaimed := false
	for i := range m.shards {
		shardIndex := uint64(i)
		s := &m.shards[i]
		if !s.mu.TryLock() {
			s.lockContended()
		}
		t := m.tableAt(shardIndex)
		if !t.flat() && (s.meta || s.minDeadline.Load() <= now) {
			before := s.count.Load()
			t = m.sweepLocked(s, shardIndex, t, now)
			reclaimed = reclaimed || s.count.Load() != before
		}
		if s.wantGroups(t) < t.groups() || (t.flat() && s.used > s.live(t)) {
			m.rebuildLocked(s, shardIndex, t, nil)
			reclaimed = true
		}
		s.mu.Unlock()
	}
	return reclaimed
}

// Close stops the background cleanup goroutine, if one was started. It is safe to
// call multiple times and leaves the map fully usable for reads and writes.
func (m *TypedMap[K, V]) Close() {
	if m.janitor == nil {
		return
	}
	if m.cleanupClosed.CompareAndSwap(false, true) {
		m.janitor.halt()
		if m.cleanerStarted.Load() {
			<-m.janitor.done
		}
	}
}

// Stats returns a point-in-time view of occupancy across all shards.
func (m *TypedMap[K, V]) Stats() TypedStats {
	now := m.now()
	st := TypedStats{Shards: len(m.shards), Evictions: m.evictions()}
	for i := range m.shards {
		t := m.viewAt(uint64(i))
		st.SlotCapacity += t.slotCapacity()
		if t.flat() {
			m.flatStats(t, &st)
			continue
		}
		for pos := uint64(0); pos < t.words(); pos++ {
			p := t.entryAt(pos)
			if p == nil {
				continue
			}
			st.UsedSlots++
			if _, state := m.readEntry((*typedEntry[K])(p), now, false); state == typedStateLive {
				st.LiveEntries++
			}
		}
	}
	if st.SlotCapacity > 0 {
		st.LoadFactor = float64(st.UsedSlots) / float64(st.SlotCapacity)
	}
	return st
}
