package alosmap

import (
	"sync/atomic"
	"unsafe"
)

func mapKeyOf[K comparable](key K, intKeys bool) Key {
	if unsafe.Sizeof(key) == unsafe.Sizeof(int64(0)) && (unsafe.Sizeof(key) != unsafe.Sizeof("") || intKeys) {
		return Key{i: *(*int64)(unsafe.Pointer(&key)), isInt: true}
	}
	return Key{s: *(*string)(unsafe.Pointer(&key))}
}

func keyedVisitor[K comparable](intKeys bool, visitor func(key Key, value any) bool) func(key K, value any) bool {
	return func(key K, value any) bool { return visitor(mapKeyOf(key, intKeys), value) }
}

func pairCollector[K comparable](intKeys bool, out *[]rangePair) func(key K, value any) bool {
	return func(key K, value any) bool {
		*out = append(*out, newRangePair(mapKeyOf(key, intKeys), value))
		return true
	}
}

type mapShardScan[K comparable] struct {
	m       *TypedMap[K, any]
	now     int64
	intKeys bool
	shard   uint64
	seq     uint64
	table   typedTable
	cursor  typedScanCursor
	groups  int
	batch   typedScanBatch
}

func (w *mapShardScan[K]) bind(m *TypedMap[K, any], now int64) {
	w.m, w.now, w.intKeys = m, now, m.keyKind == keyKindInt64
}

func (w *mapShardScan[K]) open(shardIndex uint64) {
	w.shard = shardIndex
	w.seq = w.m.shards[shardIndex].vacated.Load()
	w.table = w.m.viewAt(shardIndex)
}

func (w *mapShardScan[K]) start() {
	origin, whole := w.table.scanOrigin()
	w.cursor = typedScanCursor{origin: origin, whole: whole}
}

func (w *mapShardScan[K]) fitsOneBatch() bool {
	return w.table.mask < typedScanBatchGroups
}

func (w *mapShardScan[K]) wholeSlot(group, full uint64) *typedEntry[K] {
	return (*typedEntry[K])(atomic.LoadPointer(w.table.slot(typedSlotPos(group, full))))
}

func (w *mapShardScan[K]) gather() int {
	t := &w.table
	w.groups = t.gatherScan(w.cursor.group(*t), t.mask+1-w.cursor.step, &w.batch)
	return int(w.batch.ends[w.groups-1])
}

func (w *mapShardScan[K]) batchSlot(slot uint8) *typedEntry[K] {
	return (*typedEntry[K])(atomic.LoadPointer(w.table.slot(w.batch.base + uint64(slot))))
}

func (w *mapShardScan[K]) moved() bool {
	return w.m.shards[w.shard].vacated.Load() != w.seq
}

func (w *mapShardScan[K]) advance(cluster, seen []*typedEntry[K]) []*typedEntry[K] {
	cluster = carryCluster(cluster, &w.cursor, &w.batch, seen)
	w.cursor.step += uint64(w.groups)
	return cluster
}

func (w *mapShardScan[K]) rescan(cluster []*typedEntry[K], visitor func(key K, value any) bool) bool {
	return w.m.scanMoving(w.shard, w.table, w.now, w.cursor, cluster, typedCtrlHigh, visitor)
}

func (w *mapShardScan[K]) visit(from, to uint64, visitor func(key Key, value any) bool) bool {
	var seen [typedScanBatchEntries]*typedEntry[K]
	var clusterBuf [typedScanInline]*typedEntry[K]
	for shard := from; shard < to; shard++ {
		w.open(shard)
		if w.fitsOneBatch() {
			n := 0
			for group := uint64(0); group <= w.table.mask; group++ {
				for full := w.table.ctrl(group).Load() & typedCtrlHigh; full != 0; full &= full - 1 {
					seen[n] = w.wholeSlot(group, full)
					n++
				}
			}
			if w.moved() {
				w.start()
				if !w.rescan(clusterBuf[:0], keyedVisitor[K](w.intKeys, visitor)) {
					return false
				}
				continue
			}
			if !w.visitSeen(seen[:n], visitor) {
				return false
			}
			continue
		}
		w.start()
		cluster := clusterBuf[:0]
		for w.cursor.step <= w.table.mask {
			n := w.gather()
			for i, slot := range w.batch.slots[:n] {
				seen[i] = w.batchSlot(slot)
			}
			if w.moved() {
				if !w.rescan(cluster, keyedVisitor[K](w.intKeys, visitor)) {
					return false
				}
				break
			}
			if !w.visitSeen(seen[:n], visitor) {
				return false
			}
			cluster = w.advance(cluster, seen[:n])
		}
	}
	return true
}

func (w *mapShardScan[K]) expired(e *typedEntry[K]) bool {
	return typedExpired(w.m.deadlineCell(e).Load(), w.now)
}

func (w *mapShardScan[K]) liveValue(e *typedEntry[K]) (any, bool) {
	p := atomic.LoadPointer(e.ptrCell())
	if typedReservedPointer(p) {
		return nil, false
	}
	words := typedIfaceWords{typ: *w.m.typeCell(e), data: p}
	return *(*any)(unsafe.Pointer(&words)), true
}

func (w *mapShardScan[K]) visitSeen(seen []*typedEntry[K], visitor func(key Key, value any) bool) bool {
	timed := w.m.timed.Load()
	for _, e := range seen {
		if e == nil {
			continue
		}
		if v, live := w.liveValue(e); live && !(timed && w.expired(e)) {
			if !visitor(mapKeyOf(e.key, w.intKeys), v) {
				return false
			}
			continue
		}
		if !w.m.visitEntry(w.shard, e, w.now, keyedVisitor[K](w.intKeys, visitor)) {
			return false
		}
	}
	return true
}

func (w *mapShardScan[K]) collect(from, to uint64, out []rangePair) []rangePair {
	var seen [typedScanBatchEntries]*typedEntry[K]
	var clusterBuf [typedScanInline]*typedEntry[K]
	for shard := from; shard < to; shard++ {
		w.open(shard)
		if w.fitsOneBatch() {
			n := 0
			for group := uint64(0); group <= w.table.mask; group++ {
				for full := w.table.ctrl(group).Load() & typedCtrlHigh; full != 0; full &= full - 1 {
					seen[n] = w.wholeSlot(group, full)
					n++
				}
			}
			if w.moved() {
				w.start()
				w.rescan(clusterBuf[:0], pairCollector[K](w.intKeys, &out))
				continue
			}
			out = w.collectSeen(seen[:n], out)
			continue
		}
		w.start()
		cluster := clusterBuf[:0]
		for w.cursor.step <= w.table.mask {
			n := w.gather()
			for i, slot := range w.batch.slots[:n] {
				seen[i] = w.batchSlot(slot)
			}
			if w.moved() {
				w.rescan(cluster, pairCollector[K](w.intKeys, &out))
				break
			}
			out = w.collectSeen(seen[:n], out)
			cluster = w.advance(cluster, seen[:n])
		}
	}
	return out
}

func (w *mapShardScan[K]) collectSeen(seen []*typedEntry[K], out []rangePair) []rangePair {
	timed := w.m.timed.Load()
	for _, e := range seen {
		if e == nil {
			continue
		}
		if v, live := w.liveValue(e); live && !(timed && w.expired(e)) {
			out = append(out, newRangePair(mapKeyOf(e.key, w.intKeys), v))
			continue
		}
		w.m.visitEntry(w.shard, e, w.now, pairCollector[K](w.intKeys, &out))
	}
	return out
}
