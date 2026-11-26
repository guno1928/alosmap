package alosmap

import (
	"math"
	"runtime"
	"slices"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/guno1928/turbo"
)

const (
	typedNowUnread          int64 = math.MinInt64
	typedStampBytes               = unsafe.Sizeof(atomic.Int64{})
	typedEvictSample              = 8
	typedCounterPad               = typedHandleAlign - unsafe.Sizeof(atomic.Int64{})
	typedOwnEvictionDivisor       = 2
)

type typedBound struct {
	clock    func() int64
	shardCap int64
	evicted  []typedEvictCounter
	shared   *atomic.Int64
	budget   *typedBudget
	charged  []typedChargeCounter
}

type typedEvictCounter struct {
	n atomic.Int64
	_ [typedCounterPad]byte
}

type typedChargeCounter struct {
	n int64
	_ [typedCounterPad]byte
}

type typedBudget struct {
	live    atomic.Int64
	limit   int64
	members atomic.Pointer[typedBudgetMembers]
}

type typedBudgetMembers struct {
	pools []typedBudgetPool
	share int64
}

type typedBudgetPool interface {
	shardTotal() int
	reclaimFor(holder *typedShard, evict bool) bool
}

func newTypedBudget(limit int) *typedBudget {
	b := &typedBudget{limit: int64(limit)}
	b.members.Store(b.membersOf(nil))
	return b
}

func (b *typedBudget) membersOf(pools []typedBudgetPool) *typedBudgetMembers {
	shards := 0
	for _, pool := range pools {
		shards += pool.shardTotal()
	}
	return &typedBudgetMembers{pools: pools, share: b.limit / int64(max(shards, 1))}
}

func (b *typedBudget) join(pool typedBudgetPool) {
	b.updatePools(func(pools []typedBudgetPool) []typedBudgetPool { return append(pools, pool) })
}

func (b *typedBudget) leave(pool typedBudgetPool) {
	b.updatePools(func(pools []typedBudgetPool) []typedBudgetPool {
		return slices.DeleteFunc(pools, func(member typedBudgetPool) bool { return member == pool })
	})
}

func (b *typedBudget) updatePools(change func([]typedBudgetPool) []typedBudgetPool) {
	for {
		cur := b.members.Load()
		if b.members.CompareAndSwap(cur, b.membersOf(change(slices.Clone(cur.pools)))) {
			return
		}
	}
}

func (b *typedBudget) reserve() bool {
	for {
		cur := b.live.Load()
		if cur >= b.limit {
			return false
		}
		if b.live.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

func (b *typedBudget) evenShare() int64 {
	return b.members.Load().share
}

func (b *typedBudget) reclaimElsewhere(holder *typedShard) bool {
	pools := b.members.Load().pools
	for _, evict := range [...]bool{false, true} {
		for _, pool := range pools {
			if pool.reclaimFor(holder, evict) {
				return true
			}
		}
	}
	return false
}

type typedStamped[T any] struct {
	stamp atomic.Int64
	entry T
}

func allocStamped[T any](count int) unsafe.Pointer {
	return unsafe.Pointer(&make([]typedStamped[T], count)[0].entry)
}

func typedSaturatingAdd(deadline, step int64) int64 {
	if deadline > typedNever-step {
		return typedNever
	}
	return max(deadline+step, typedLowestDeadline)
}

func typedBoundedShards(shardCount, maxSize int) int {
	if maxSize <= 0 {
		return shardCount
	}
	return min(shardCount, floorPowerOfTwo(max(1, maxSize/minBoundedShardEntries)))
}

func (m *TypedMap[K, V]) initBound(cfg config) {
	if cfg.clock != nil {
		m.customClock = true
		m.bound.clock = cfg.clock
	}
	if cfg.maxSize <= 0 {
		return
	}
	m.bounded = true
	m.bound.shardCap = int64(cfg.maxSize / len(m.shards))
	m.bound.evicted = make([]typedEvictCounter, len(m.shards))
	m.timedStride += typedStampBytes
	m.plainStride = m.timedStride
}

// ShardCount returns the number of shards the map was built with.
func (m *TypedMap[K, V]) ShardCount() int {
	return len(m.shards)
}

func (m *TypedMap[K, V]) now() int64 {
	if m.customClock {
		return m.bound.clock()
	}
	return typedClock()
}

func (m *TypedMap[K, V]) exactNow() int64 {
	if m.customClock {
		return m.bound.clock()
	}
	return exactMonotonicNow()
}

func (m *TypedMap[K, V]) writeDeadline(ttl time.Duration) int64 {
	return m.deadlineFrom(m.exactNow(), ttl)
}

func (m *TypedMap[K, V]) deadlineFrom(now int64, ttl time.Duration) int64 {
	return typedSaturatingAdd(now, int64(ttl))
}

func (m *TypedMap[K, V]) deadlineSaturates(now int64, ttl time.Duration) bool {
	return now > typedNever-int64(ttl)
}

func typedExpired(deadline, now int64) bool {
	return deadline <= now && deadline != typedNever
}

func lowerMinDeadline(cell *atomic.Int64, deadline int64) {
	for {
		cur := cell.Load()
		if deadline >= cur || cell.CompareAndSwap(cur, deadline) {
			return
		}
	}
}

func (m *TypedMap[K, V]) noteSpent(e *typedEntry[K]) {
	if m.bounded {
		m.shards[*e.hashCell()&m.shardMask].minDeadline.Store(typedNowUnread)
	}
}

func (m *TypedMap[K, V]) allocStampedTimed(count int) unsafe.Pointer {
	switch {
	case m.isIface():
		return m.ifaceAllocStampedTimed(count)
	case m.wide && m.wideBoxed() && m.bare:
		return allocStamped[typedBoxTimedEntry[K]](count)
	case m.wide && m.wideBoxed():
		return allocStamped[typedBoxHashedTimedEntry[K]](count)
	case m.wide && m.wideDual() && m.bare:
		return allocStamped[typedWideTimedEntry[K, typedWideCellPair[V]]](count)
	case m.wide && m.wideDual():
		return allocStamped[typedWideHashedTimedEntry[K, typedWideCellPair[V]]](count)
	case m.wide && m.bare:
		return allocStamped[typedWideTimedEntry[K, V]](count)
	case m.wide:
		return allocStamped[typedWideHashedTimedEntry[K, V]](count)
	case m.bare && m.valPtr:
		return allocStamped[typedPtrTimedEntry[K]](count)
	case m.bare:
		return allocStamped[typedTimedEntry[K]](count)
	case m.valPtr:
		return allocStamped[typedPtrHashedTimedEntry[K]](count)
	default:
		return allocStamped[typedHashedTimedEntry[K]](count)
	}
}

func (m *TypedMap[K, V]) allocStampedMeta() *typedEntry[K] {
	if m.valPtr {
		return (*typedEntry[K])(allocStamped[typedPtrMetaEntry[K]](1))
	}
	return (*typedEntry[K])(allocStamped[typedMetaEntry[K]](1))
}

func (m *TypedMap[K, V]) stampCell(e *typedEntry[K]) *atomic.Int64 {
	return (*atomic.Int64)(unsafe.Add(unsafe.Pointer(e), -int(typedStampBytes)))
}

func (m *TypedMap[K, V]) touch(e *typedEntry[K]) {
	if m.bounded {
		m.stampWrite(e)
	}
}

func (m *TypedMap[K, V]) stampWrite(e *typedEntry[K]) {
	now := m.now()
	stampAt(m.stampCell(e), now)
	if m.isIface() && !m.ifaceSealed(e) || !m.isIface() && !m.sealed(e) {
		return
	}
	if moved, _, _ := m.seek(e.key); moved != nil && moved != e {
		stampAt(m.stampCell(moved), now)
	}
}

func (m *TypedMap[K, V]) stampNow(e *typedEntry[K]) {
	stampAt(m.stampCell(e), m.now())
}

func stampAt(cell *atomic.Int64, now int64) {
	if cell.Load() != now {
		cell.Store(now)
	}
}

func (m *TypedMap[K, V]) carryStamp(from, to *typedEntry[K]) *typedEntry[K] {
	if m.bounded {
		m.stampCell(to).Store(m.stampCell(from).Load())
	}
	return to
}

func (m *TypedMap[K, V]) joinBudget(b *typedBudget) {
	if b == nil || !m.bounded {
		return
	}
	m.bound.budget = b
	m.bound.shared = &b.live
	m.bound.charged = make([]typedChargeCounter, len(m.shards))
	b.join(m)
}

func (m *TypedMap[K, V]) leaveBudget() {
	if b := m.bound.budget; b != nil {
		b.leave(m)
	}
}

func (m *TypedMap[K, V]) shardTotal() int {
	return len(m.shards)
}

func (m *TypedMap[K, V]) settleLocked(s *typedShard, shardIndex uint64) {
	charged := &m.bound.charged[shardIndex].n
	if count := s.count.Load(); count != *charged {
		m.bound.shared.Add(count - *charged)
		*charged = count
	}
}

func (m *TypedMap[K, V]) chargeLocked(shardIndex uint64) bool {
	if !m.bound.budget.reserve() {
		return false
	}
	m.bound.charged[shardIndex].n++
	return true
}

func (m *TypedMap[K, V]) releaseChargesLocked(s *typedShard, shardIndex uint64) {
	if m.bound.shared != nil {
		m.settleLocked(s, shardIndex)
	}
}

func (m *TypedMap[K, V]) evictLocked(s *typedShard, shardIndex uint64, t typedTable, now int64) bool {
	victim, victimPos := m.sampleVictimLocked(t, now)
	if victim == nil {
		return false
	}
	var evicted V
	if m.removeLocked(s, t, victimPos, victim, &evicted) {
		m.bound.evicted[shardIndex].n.Add(1)
	}
	return true
}

func (m *TypedMap[K, V]) sweepExpiredLocked(s *typedShard, shardIndex uint64, t typedTable, now int64) typedTable {
	if s.minDeadline.Load() > now {
		return t
	}
	t = m.sweepLocked(s, shardIndex, t, now)
	m.settleLocked(s, shardIndex)
	return t
}

func (m *TypedMap[K, V]) admitSharedLocked(s *typedShard, t typedTable, pos, h uint64, key K) (typedTable, uint64) {
	shardIndex := h & m.shardMask
	m.settleLocked(s, shardIndex)
	if m.chargeLocked(shardIndex) {
		return t, pos
	}
	now := m.now()
	if swept := m.sweepExpiredLocked(s, shardIndex, t, now); swept != t {
		t = swept
		_, pos = m.locate(t, h, key)
	}
	b := m.bound.budget
	ownFloor := b.evenShare() / typedOwnEvictionDivisor
	for !m.chargeLocked(shardIndex) {
		switch count := s.count.Load(); {
		case count > 0 && count >= ownFloor:
			m.evictLocked(s, shardIndex, t, now)
		case b.reclaimElsewhere(s):
		case count > 0:
			m.evictLocked(s, shardIndex, t, now)
		default:
			runtime.Gosched()
		}
	}
	return t, pos
}

func (m *TypedMap[K, V]) reclaimFor(holder *typedShard, evict bool) bool {
	for i := range m.shards {
		s := &m.shards[i]
		if s == holder || !s.mu.TryLock() {
			continue
		}
		reclaimed := m.reclaimShardLocked(s, uint64(i), evict)
		s.mu.Unlock()
		if reclaimed {
			return true
		}
	}
	return false
}

func (m *TypedMap[K, V]) reclaimShardLocked(s *typedShard, shardIndex uint64, evict bool) bool {
	now := m.now()
	t := m.sweepExpiredLocked(s, shardIndex, m.tableAt(shardIndex), now)
	m.settleLocked(s, shardIndex)
	if m.bound.shared.Load() < m.bound.budget.limit {
		return true
	}
	if !evict || s.count.Load() == 0 {
		return false
	}
	return m.evictLocked(s, shardIndex, t, now)
}

func (m *TypedMap[K, V]) admitLocked(s *typedShard, t typedTable, pos, h uint64, key K) (typedTable, uint64) {
	if m.bound.shared != nil {
		return m.admitSharedLocked(s, t, pos, h, key)
	}
	if s.count.Load() < m.bound.shardCap {
		return t, pos
	}
	shardIndex := h & m.shardMask
	now := m.now()
	if s.minDeadline.Load() <= now {
		if swept := m.sweepLocked(s, shardIndex, t, now); swept != t {
			t = swept
			_, pos = m.locate(t, h, key)
		}
		if s.count.Load() < m.bound.shardCap {
			return t, pos
		}
	}
	m.evictLocked(s, shardIndex, t, now)
	return t, pos
}

func (m *TypedMap[K, V]) sampleVictimLocked(t typedTable, now int64) (*typedEntry[K], uint64) {
	var victim *typedEntry[K]
	var victimPos uint64
	var oldest int64
	sampled := 0
	group := turbo.Uint64() & t.mask
	for scanned := uint64(0); scanned <= t.mask; scanned++ {
		for full := t.ctrl(group).Load() & typedCtrlHigh; full != 0; full &= full - 1 {
			pos := typedSlotPos(group, full)
			e := (*typedEntry[K])(atomic.LoadPointer(t.slot(pos)))
			if _, state := m.readEntry(e, now, false); state != typedStateLive {
				return e, pos
			}
			if stamp := m.stampCell(e).Load(); victim == nil || stamp < oldest {
				victim, victimPos, oldest = e, pos, stamp
			}
			if sampled++; sampled == typedEvictSample {
				return victim, victimPos
			}
		}
		group = (group + 1) & t.mask
	}
	return victim, victimPos
}

func (m *TypedMap[K, V]) evictions() int64 {
	var total int64
	for i := range m.bound.evicted {
		total += m.bound.evicted[i].n.Load()
	}
	return total
}
