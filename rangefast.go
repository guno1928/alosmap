package alosmap

import (
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"
)

const (
	parallelRangeThreshold   = 1024
	minRangeEntriesPerWorker = 2048
	rangeHandoffMinLive      = 4096
	rangeChunkEntries        = 1024
	rangeSlabSlack           = 8
	rangeLargeJobHelpers     = 3
)

type rangePair struct {
	keyData unsafe.Pointer
	keyWord int64
	value   any
}

var rangeIntKeyTag byte

func newRangePair(key Key, value any) rangePair {
	if key.isInt {
		return rangePair{keyData: unsafe.Pointer(&rangeIntKeyTag), keyWord: key.i, value: value}
	}
	return rangePair{keyData: unsafe.Pointer(unsafe.StringData(key.s)), keyWord: int64(len(key.s)), value: value}
}

func (p *rangePair) key() Key {
	if p.keyData == unsafe.Pointer(&rangeIntKeyTag) {
		return Key{i: p.keyWord, isInt: true}
	}
	return Key{s: unsafe.String((*byte)(p.keyData), int(p.keyWord))}
}

type rangeView struct {
	strs      *TypedMap[string, any]
	ints      *TypedMap[int64, any]
	strNow    int64
	intNow    int64
	strShards int
	shards    int
}

func (m *Map) rangeView() rangeView {
	v := rangeView{strs: m.strs, strNow: m.strs.now()}
	if m.strs.populated.Load() {
		v.strShards = len(m.strs.shards)
	}
	v.shards = v.strShards
	if ints := m.ints.Load(); ints != nil {
		v.ints, v.intNow = ints, ints.now()
		v.shards += len(ints.shards)
	}
	return v
}

func (v *rangeView) live() int64 {
	var total int64
	if v.strShards > 0 {
		total = int64(v.strs.Len())
	}
	if v.ints != nil {
		total += int64(v.ints.Len())
	}
	return total
}

func (v *rangeView) shardLive(shard int) int64 {
	if shard < v.strShards {
		return v.strs.shards[shard].count.Load()
	}
	return v.ints.shards[shard-v.strShards].count.Load()
}

type mapRangeScan struct {
	strs mapShardScan[string]
	ints mapShardScan[int64]
}

func (v *rangeView) bindScan(sc *mapRangeScan) {
	sc.strs.bind(v.strs, v.strNow)
	if v.ints != nil {
		sc.ints.bind(v.ints, v.intNow)
	}
}

func (v *rangeView) split(from, to int) (strFrom, strTo, intFrom, intTo uint64) {
	strFrom, strTo = uint64(min(from, v.strShards)), uint64(min(to, v.strShards))
	intFrom, intTo = uint64(max(from, v.strShards)-v.strShards), uint64(max(to, v.strShards)-v.strShards)
	return strFrom, strTo, intFrom, intTo
}

func (v *rangeView) collectShards(sc *mapRangeScan, from, to int, out []rangePair) []rangePair {
	strFrom, strTo, intFrom, intTo := v.split(from, to)
	if strFrom < strTo {
		out = sc.strs.collect(strFrom, strTo, out)
	}
	if intFrom < intTo {
		out = sc.ints.collect(intFrom, intTo, out)
	}
	return out
}

func (v *rangeView) visitShards(sc *mapRangeScan, from, to int, visitor func(key Key, value any) bool) bool {
	strFrom, strTo, intFrom, intTo := v.split(from, to)
	if strFrom < strTo && !sc.strs.visit(strFrom, strTo, visitor) {
		return false
	}
	return intFrom >= intTo || sc.ints.visit(intFrom, intTo, visitor)
}

// Range visits the current live entries in the map.
//
// Range does not consume hits. Iteration order is unspecified. When concurrent writes
// occur, Range provides an eventually consistent traversal rather than a locked
// snapshot. Returning false from visitor stops iteration early.
func (m *Map) Range(visitor func(key Key, value any) bool) {
	v := m.rangeView()
	helpers, chunkShards := v.handoffPlan()
	if helpers == 0 {
		var sc mapRangeScan
		v.bindScan(&sc)
		v.visitShards(&sc, 0, v.shards, visitor)
		return
	}
	job := acquireRangeJob(v, chunkShards, helpers)
	for range helpers {
		go job.help()
	}
	job.finish(job.visit(visitor))
}

func (v *rangeView) handoffPlan() (helpers, chunkShards int) {
	procs := runtime.GOMAXPROCS(0)
	if procs < 2 || v.shards < 2 {
		return 0, 0
	}
	totalLive := v.live()
	if totalLive < rangeHandoffMinLive {
		return 0, 0
	}
	chunkShards = min(v.shards, max(1, int(rangeChunkEntries*int64(v.shards)/totalLive)))
	helpers = min(procs-1, divideRoundUp(v.shards, chunkShards)-1)
	if totalLive >= rangeChunkEntries*int64(v.shards) {
		helpers = min(helpers, rangeLargeJobHelpers)
	}
	return helpers, chunkShards
}

// RangePar is like Range but may visit entries from several goroutines in
// parallel. The supplied visitor must be safe to call concurrently; protect any
// shared state with atomics, channels, or a mutex. Small maps are visited on the
// calling goroutine.
//
// Returning false from visitor stops the iteration: every other worker makes at
// most one more call, the one it had already begun, before it observes the stop.
//
// The visitor may run on worker goroutines, so a panic in it cannot be
// recovered by the caller and crashes the program.
//
// Iteration order is undefined.
func (m *Map) RangePar(visitor func(key Key, value any) bool) {
	v := m.rangeView()
	workers := v.parallelWorkers()
	if workers <= 1 {
		var sc mapRangeScan
		v.bindScan(&sc)
		v.visitShards(&sc, 0, v.shards, visitor)
		return
	}
	visitRangeParallel(v, workers, visitor)
}

type parallelStopLine struct {
	_    [typedHandleAlign]byte
	flag atomic.Bool
	_    [typedHandleAlign - 1]byte
}

func newParallelStop() *atomic.Bool {
	return &new(parallelStopLine).flag
}

func visitRangeParallel(v rangeView, workers int, visitor func(key Key, value any) bool) {
	stopped := newParallelStop()
	var claimed atomic.Int64
	var wg sync.WaitGroup
	guarded := func(key Key, value any) bool {
		if stopped.Load() {
			return false
		}
		if !visitor(key, value) {
			stopped.Store(true)
			return false
		}
		return true
	}
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			var sc mapRangeScan
			v.bindScan(&sc)
			for shard := int(claimed.Add(1) - 1); shard < v.shards && !stopped.Load(); shard = int(claimed.Add(1) - 1) {
				if !v.visitShards(&sc, shard, shard+1, guarded) {
					stopped.Store(true)
				}
			}
		}()
	}
	wg.Wait()
}

func (v *rangeView) parallelWorkers() int {
	procs := runtime.GOMAXPROCS(0)
	if procs < 2 || v.shards < 2 {
		return 1
	}
	totalLive := v.live()
	if totalLive < parallelRangeThreshold {
		return 1
	}
	return max(1, min(procs, v.shards, int(totalLive/minRangeEntriesPerWorker)))
}

type rangeJob struct {
	view        rangeView
	chunkShards int
	chunks      int
	claimed     atomic.Int64
	stopped     atomic.Bool
	collecting  atomic.Int64
	refs        atomic.Int64
	collected   []atomic.Bool
	visited     []bool
	slabs       *rangeSlabs
	help        func()
}

type rangeSlabs struct {
	chunks [][]rangePair
}

var rangeJobPool = sync.Pool{
	New: func() any {
		return &rangeJob{}
	},
}

var rangeSlabsPool = sync.Pool{
	New: func() any {
		return &rangeSlabs{}
	},
}

func acquireRangeJob(view rangeView, chunkShards, helpers int) *rangeJob {
	j := rangeJobPool.Get().(*rangeJob)
	if j.help == nil {
		j.help = j.collectClaimedChunks
	}
	chunks := divideRoundUp(view.shards, chunkShards)
	j.view = view
	j.chunkShards = chunkShards
	j.chunks = chunks
	j.claimed.Store(0)
	j.stopped.Store(false)
	j.refs.Store(int64(helpers) + 1)
	if cap(j.collected) < chunks {
		j.collected = make([]atomic.Bool, chunks)
		j.visited = make([]bool, chunks)
	} else {
		j.collected = j.collected[:chunks]
		for c := range j.collected {
			j.collected[c].Store(false)
		}
		j.visited = j.visited[:chunks]
		clear(j.visited)
	}
	j.slabs = acquireRangeSlabs(chunks)
	return j
}

func acquireRangeSlabs(chunks int) *rangeSlabs {
	s := rangeSlabsPool.Get().(*rangeSlabs)
	if cap(s.chunks) < chunks {
		grown := make([][]rangePair, chunks)
		copy(grown, s.chunks[:cap(s.chunks)])
		s.chunks = grown
	} else {
		s.chunks = s.chunks[:chunks]
	}
	return s
}

func releaseRangeSlabs(s *rangeSlabs) {
	for c := range s.chunks {
		s.reset(c)
	}
	rangeSlabsPool.Put(s)
}

func (s *rangeSlabs) reset(c int) {
	clear(s.chunks[c])
	s.chunks[c] = s.chunks[c][:0]
}

func (j *rangeJob) claim() (int, bool) {
	c := int(j.claimed.Add(1) - 1)
	return c, c < j.chunks
}

func (j *rangeJob) bounds(c int) (int, int) {
	from := c * j.chunkShards
	return from, min(from+j.chunkShards, j.view.shards)
}

func (j *rangeJob) finish(completed bool) {
	if !completed {
		j.stopped.Store(true)
		for j.collecting.Load() != 0 {
			runtime.Gosched()
		}
	}
	releaseRangeSlabs(j.slabs)
	j.slabs = nil
	j.release()
}

func (j *rangeJob) release() {
	if j.refs.Add(-1) == 0 {
		j.view = rangeView{}
		rangeJobPool.Put(j)
	}
}

func (j *rangeJob) collectClaimedChunks() {
	var sc mapRangeScan
	j.view.bindScan(&sc)
	for j.collectNextChunk(&sc) {
	}
	j.release()
}

func (j *rangeJob) collectNextChunk(sc *mapRangeScan) bool {
	j.collecting.Add(1)
	c, ok := j.claim()
	ok = ok && !j.stopped.Load()
	if ok {
		j.collectChunk(sc, c)
		j.collected[c].Store(true)
	}
	j.collecting.Add(-1)
	return ok
}

func (j *rangeJob) collectChunk(sc *mapRangeScan, c int) {
	from, to := j.bounds(c)
	var live int64
	for shard := from; shard < to; shard++ {
		live += j.view.shardLive(shard)
	}
	buf := j.slabs.chunks[c][:0]
	if int64(cap(buf)) < live {
		buf = make([]rangePair, 0, live+rangeSlabSlack)
	}
	for shard := from; shard < to && !j.stopped.Load(); shard++ {
		buf = j.view.collectShards(sc, shard, shard+1, buf)
	}
	j.slabs.chunks[c] = buf
}

func (j *rangeJob) visit(visitor func(key Key, value any) bool) bool {
	var sc mapRangeScan
	j.view.bindScan(&sc)
	remaining := j.chunks
	first := 0
	for remaining > 0 {
		visitedSlab := false
		claimedChunks := min(int(j.claimed.Load()), j.chunks)
		for c := first; c < claimedChunks; c++ {
			if j.visited[c] || !j.collected[c].Load() {
				continue
			}
			j.visited[c] = true
			remaining--
			visitedSlab = true
			if !visitRangePairs(j.slabs.chunks[c], visitor) {
				return false
			}
			j.slabs.reset(c)
		}
		for first < j.chunks && j.visited[first] {
			first++
		}
		if c, ok := j.claim(); ok {
			j.visited[c] = true
			remaining--
			from, to := j.bounds(c)
			if !j.view.visitShards(&sc, from, to, visitor) {
				return false
			}
			continue
		}
		if !visitedSlab {
			runtime.Gosched()
		}
	}
	return true
}

func visitRangePairs(pairs []rangePair, visitor func(key Key, value any) bool) bool {
	for i := range pairs {
		p := &pairs[i]
		if !visitor(p.key(), p.value) {
			return false
		}
	}
	return true
}
