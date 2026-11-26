package benchmarks

import (
	"sync"
	"testing"

	"github.com/guno1928/alosmap"
	cmap "github.com/orcaman/concurrent-map/v2"
	"github.com/puzpuzpuz/xsync/v4"
	"gitlab.skybyte.cloud/tumult1337/tmap"
)

type anyStore interface {
	Load(k string) (any, bool)
	Store(k string, v any)
	Delete(k string)
	Range(fn func(k string, v any) bool)
}

type mapAnyStore struct{ m *alosmap.Map }

func (s mapAnyStore) Load(k string) (any, bool) { return s.m.Load(alosmap.S(k)) }
func (s mapAnyStore) Store(k string, v any)     { s.m.Store(alosmap.S(k), v) }
func (s mapAnyStore) Delete(k string)           { s.m.Delete(alosmap.S(k)) }
func (s mapAnyStore) Range(fn func(k string, v any) bool) {
	s.m.Range(func(key alosmap.Key, v any) bool { return fn(key.StringVal(), v) })
}

type syncAnyStore struct{ m *sync.Map }

func (s syncAnyStore) Load(k string) (any, bool) { return s.m.Load(k) }
func (s syncAnyStore) Store(k string, v any)     { s.m.Store(k, v) }
func (s syncAnyStore) Delete(k string)           { s.m.Delete(k) }
func (s syncAnyStore) Range(fn func(k string, v any) bool) {
	s.m.Range(func(key, v any) bool { return fn(key.(string), v) })
}

type rwAnyStore struct {
	mu *sync.RWMutex
	m  map[string]any
}

func (s rwAnyStore) Load(k string) (any, bool) {
	s.mu.RLock()
	v, ok := s.m[k]
	s.mu.RUnlock()
	return v, ok
}
func (s rwAnyStore) Store(k string, v any) { s.mu.Lock(); s.m[k] = v; s.mu.Unlock() }
func (s rwAnyStore) Delete(k string)       { s.mu.Lock(); delete(s.m, k); s.mu.Unlock() }
func (s rwAnyStore) Range(fn func(k string, v any) bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for k, v := range s.m {
		if !fn(k, v) {
			break
		}
	}
}

type cmapAnyStore struct {
	m cmap.ConcurrentMap[string, any]
}

func (s cmapAnyStore) Load(k string) (any, bool) { return s.m.Get(k) }
func (s cmapAnyStore) Store(k string, v any)     { s.m.Set(k, v) }
func (s cmapAnyStore) Delete(k string)           { s.m.Remove(k) }
func (s cmapAnyStore) Range(fn func(k string, v any) bool) {
	stop := false
	s.m.IterCb(func(k string, v any) {
		if !stop && !fn(k, v) {
			stop = true
		}
	})
}

type anyStoreMaker struct {
	name string
	make func(capacity int) anyStore
}

var anyStoreMakers = []anyStoreMaker{
	{"alosmap_any", func(n int) anyStore {
		return mapAnyStore{alosmap.New(alosmap.WithCapacity(n), alosmap.WithoutCleanup())}
	}},
	{"sync.Map", func(int) anyStore { return syncAnyStore{&sync.Map{}} }},
	{"map+RWMutex_anyv", func(n int) anyStore { return rwAnyStore{mu: &sync.RWMutex{}, m: make(map[string]any, n)} }},
	{"xsync_anyv", func(n int) anyStore { return xsync.NewMap[string, any](xsync.WithPresize(n)) }},
	{"tmap_anyv", func(n int) anyStore { return tmap.New[string, any](tmap.WithPresize(n)) }},
	{"cmap_anyv", func(int) anyStore { return cmapAnyStore{cmap.New[any]()} }},
}

func filledAnyStore(mk anyStoreMaker, keys []string) anyStore {
	m := mk.make(len(keys))
	for i, k := range keys {
		m.Store(k, int64(i))
	}
	return m
}

func benchAnyInsert(b *testing.B) {
	keys := stringKeys(benchN)
	for _, mk := range anyStoreMakers {
		b.Run(mk.name, func(b *testing.B) {
			b.ReportAllocs()
			m := mk.make(benchN)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				m.Store(keys[i%benchN], int64(i))
				if (i+1)%benchN == 0 {
					b.StopTimer()
					m = mk.make(benchN)
					b.StartTimer()
				}
			}
		})
	}
}

func benchAnyParallel(b *testing.B, op func(m anyStore, k string, i int)) {
	keys := stringKeys(benchN)
	for _, mk := range anyStoreMakers {
		b.Run(mk.name, func(b *testing.B) {
			m := filledAnyStore(mk, keys)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					op(m, keys[i%benchN], i)
					i++
				}
			})
		})
	}
}

func benchAnyRange(b *testing.B, writing bool) {
	keys := stringKeys(benchN)
	for _, mk := range anyStoreMakers {
		b.Run(mk.name, func(b *testing.B) {
			m := filledAnyStore(mk, keys)
			stop := make(chan struct{})
			var wg sync.WaitGroup
			if writing {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; ; i++ {
						select {
						case <-stop:
							return
						default:
							m.Store(keys[i%benchN], int64(i))
						}
					}
				}()
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				m.Range(func(string, any) bool { return true })
			}
			b.StopTimer()
			close(stop)
			wg.Wait()
		})
	}
}

func anyLoadOp(m anyStore, k string, _ int) { m.Load(k) }

func anyStoreOp(m anyStore, k string, i int) { m.Store(k, int64(i)) }

func anyMixedOp(readPct int) func(m anyStore, k string, i int) {
	return func(m anyStore, k string, i int) {
		if i%100 < readPct {
			m.Load(k)
		} else {
			m.Store(k, int64(i))
		}
	}
}

func anyDeleteOp(m anyStore, k string, i int) {
	if i&1 == 0 {
		m.Delete(k)
	} else {
		m.Store(k, int64(i))
	}
}

func BenchmarkXA_Insert(b *testing.B) { benchAnyInsert(b) }

func BenchmarkXA_ParallelRead(b *testing.B) { benchAnyParallel(b, anyLoadOp) }

func BenchmarkXA_ParallelStore(b *testing.B) { benchAnyParallel(b, anyStoreOp) }

func BenchmarkXA_Mixed90Read(b *testing.B) { benchAnyParallel(b, anyMixedOp(90)) }

func BenchmarkXA_Mixed50Read(b *testing.B) { benchAnyParallel(b, anyMixedOp(50)) }

func BenchmarkXA_Delete(b *testing.B) { benchAnyParallel(b, anyDeleteOp) }

func BenchmarkXA_Range(b *testing.B) { benchAnyRange(b, false) }

func BenchmarkXA_RangeWhileWriting(b *testing.B) { benchAnyRange(b, true) }

func BenchmarkXA_HotKeyRead(b *testing.B) {
	for _, mk := range anyStoreMakers {
		b.Run(mk.name, func(b *testing.B) {
			m := mk.make(8)
			m.Store("hot", int64(42))
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					m.Load("hot")
				}
			})
		})
	}
}
