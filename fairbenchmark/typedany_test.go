package benchmarks

import (
	"sync"

	"github.com/guno1928/alosmap"
	cmap "github.com/orcaman/concurrent-map/v2"
	"github.com/puzpuzpuz/xsync/v4"
	"gitlab.skybyte.cloud/tumult1337/tmap"
)

type xsyncAnyAd[V any] struct{ m *xsync.Map[string, any] }

func (a xsyncAnyAd[V]) Store(k string, v V) { a.m.Store(k, v) }
func (a xsyncAnyAd[V]) Load(k string) (V, bool) {
	r, ok := a.m.Load(k)
	if !ok {
		var z V
		return z, false
	}
	return r.(V), true
}
func (a xsyncAnyAd[V]) Delete(k string) { a.m.Delete(k) }
func (a xsyncAnyAd[V]) LoadOrStore(k string, v V) (V, bool) {
	r, loaded := a.m.LoadOrStore(k, v)
	return r.(V), loaded
}
func (a xsyncAnyAd[V]) Range(fn func(k string, v V) bool) {
	a.m.Range(func(k string, v any) bool { return fn(k, v.(V)) })
}
func (a xsyncAnyAd[V]) Len() int { return a.m.Size() }

func xsyncAnyMaker[V any](n int) concMap[V] {
	if n > 0 {
		return xsyncAnyAd[V]{xsync.NewMap[string, any](xsync.WithPresize(n))}
	}
	return xsyncAnyAd[V]{xsync.NewMap[string, any]()}
}

type rwAnyAd[V any] struct {
	mu *sync.RWMutex
	m  map[string]any
}

func (a rwAnyAd[V]) Store(k string, v V) { a.mu.Lock(); a.m[k] = v; a.mu.Unlock() }
func (a rwAnyAd[V]) Load(k string) (V, bool) {
	a.mu.RLock()
	r, ok := a.m[k]
	a.mu.RUnlock()
	if !ok {
		var z V
		return z, false
	}
	return r.(V), true
}
func (a rwAnyAd[V]) Delete(k string) { a.mu.Lock(); delete(a.m, k); a.mu.Unlock() }
func (a rwAnyAd[V]) LoadOrStore(k string, v V) (V, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if ex, ok := a.m[k]; ok {
		return ex.(V), true
	}
	a.m[k] = v
	return v, false
}
func (a rwAnyAd[V]) Range(fn func(k string, v V) bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	for k, v := range a.m {
		if !fn(k, v.(V)) {
			break
		}
	}
}
func (a rwAnyAd[V]) Len() int { a.mu.RLock(); n := len(a.m); a.mu.RUnlock(); return n }

func rwAnyMaker[V any](n int) concMap[V] {
	return rwAnyAd[V]{mu: &sync.RWMutex{}, m: make(map[string]any, max(n, 0))}
}

type tmapAnyAd[V any] struct{ m *tmap.Map[string, any] }

func (a tmapAnyAd[V]) Store(k string, v V) { a.m.Store(k, v) }
func (a tmapAnyAd[V]) Load(k string) (V, bool) {
	r, ok := a.m.Load(k)
	if !ok {
		var z V
		return z, false
	}
	return r.(V), true
}
func (a tmapAnyAd[V]) Delete(k string) { a.m.Delete(k) }
func (a tmapAnyAd[V]) LoadOrStore(k string, v V) (V, bool) {
	r, loaded := a.m.LoadOrStore(k, v)
	return r.(V), loaded
}
func (a tmapAnyAd[V]) Range(fn func(k string, v V) bool) {
	a.m.Range(func(k string, v any) bool { return fn(k, v.(V)) })
}
func (a tmapAnyAd[V]) Len() int { return a.m.Len() }

func tmapAnyMaker[V any](n int) concMap[V] {
	if n > 0 {
		return tmapAnyAd[V]{tmap.New[string, any](tmap.WithPresize(n))}
	}
	return tmapAnyAd[V]{tmap.New[string, any]()}
}

type cmapAnyAd[V any] struct {
	m cmap.ConcurrentMap[string, any]
}

func (a cmapAnyAd[V]) Store(k string, v V) { a.m.Set(k, v) }
func (a cmapAnyAd[V]) Load(k string) (V, bool) {
	r, ok := a.m.Get(k)
	if !ok {
		var z V
		return z, false
	}
	return r.(V), true
}
func (a cmapAnyAd[V]) Delete(k string) { a.m.Remove(k) }
func (a cmapAnyAd[V]) LoadOrStore(k string, v V) (V, bool) {
	if a.m.SetIfAbsent(k, v) {
		return v, false
	}
	ex, _ := a.m.Get(k)
	return ex.(V), true
}
func (a cmapAnyAd[V]) Range(fn func(k string, v V) bool) {
	stop := false
	a.m.IterCb(func(k string, v any) {
		if stop {
			return
		}
		if !fn(k, v.(V)) {
			stop = true
		}
	})
}
func (a cmapAnyAd[V]) Len() int { return a.m.Count() }

func cmapAnyMaker[V any](int) concMap[V] {
	return cmapAnyAd[V]{cmap.New[any]()}
}

type alosTypedAnyAd[V any] struct {
	m *alosmap.TypedMap[string, any]
}

func (a alosTypedAnyAd[V]) Store(k string, v V) { a.m.Store(k, v) }
func (a alosTypedAnyAd[V]) Load(k string) (V, bool) {
	r, ok := a.m.Load(k)
	if !ok {
		var z V
		return z, false
	}
	return r.(V), true
}
func (a alosTypedAnyAd[V]) Delete(k string) { a.m.Delete(k) }
func (a alosTypedAnyAd[V]) LoadOrStore(k string, v V) (V, bool) {
	r, loaded := a.m.LoadOrStore(k, v)
	return r.(V), loaded
}
func (a alosTypedAnyAd[V]) Range(fn func(k string, v V) bool) {
	a.m.Range(func(k string, v any) bool { return fn(k, v.(V)) })
}
func (a alosTypedAnyAd[V]) Len() int { return a.m.Len() }

func typedAnyMaker[V any](n int) concMap[V] {
	if n > 0 {
		return alosTypedAnyAd[V]{alosmap.NewTypedSized[string, any](n, 0, alosmap.WithoutCleanup())}
	}
	return alosTypedAnyAd[V]{alosmap.NewTyped[string, any](alosmap.WithoutCleanup())}
}

func typedAnyMaps[V any]() []namedMap[V] {
	return []namedMap[V]{
		{"alosmap_typed_any", typedAnyMaker[V]},
		{"xsync_anyv", xsyncAnyMaker[V]},
		{"map+RWMutex_anyv", rwAnyMaker[V]},
		{"tmap_anyv", tmapAnyMaker[V]},
		{"cmap_anyv", cmapAnyMaker[V]},
	}
}
