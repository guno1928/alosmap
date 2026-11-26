package alosmap

import (
	"reflect"
	"sync/atomic"
	"unsafe"
)

func typedValuesEqual[V any](left, right V) bool {
	return any(left) == any(right)
}

func interfaceValuesEqual(left, right any) (equal bool) {
	defer func() {
		if recover() != nil {
			equal = false
		}
	}()
	return left == right
}

func (m *TypedMap[K, V]) valuesEqual(left, right V) bool {
	if m.isIface() && m.iface.equal != nil {
		return m.iface.equal(any(left), any(right))
	}
	if m.interfaceValue {
		return interfaceValuesEqual(any(left), any(right))
	}
	return typedValuesEqual(left, right)
}

func bitwiseComparable(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Pointer, reflect.UnsafePointer, reflect.Chan:
		return true
	case reflect.Array:
		return t.Len() == 0 || bitwiseComparable(t.Elem())
	case reflect.Struct:
		var covered uintptr
		for i := 0; i < t.NumField(); i++ {
			field := t.Field(i)
			if field.Name == "_" || !bitwiseComparable(field.Type) {
				return false
			}
			covered += field.Type.Size()
		}
		return covered == t.Size()
	default:
		return false
	}
}

func CompareAndSwap[K, V comparable](m *TypedMap[K, V], key K, old, new V) bool {
	return m.compareAndSwap(key, old, new)
}

func CompareAndSwapWithOptions[K, V comparable](m *TypedMap[K, V], key K, old, new V, opt EntryOptions) bool {
	return m.compareAndSwapWithOptions(key, old, new, opt)
}

func CompareAndDelete[K, V comparable](m *TypedMap[K, V], key K, old V) bool {
	return m.compareAndDelete(key, old)
}

func (m *TypedMap[K, V]) requireComparable() {
	if m.incomparable {
		panic("alosmap: TypedMap compare operation on a value type that is not comparable")
	}
}

func (m *TypedMap[K, V]) replaceMatchingPointer(e *typedEntry[K], old V, next unsafe.Pointer) bool {
	if m.isIface() {
		return m.ifaceReplaceMatching(e, old, next)
	}
	cell := e.ptrCell()
	for {
		current := atomic.LoadPointer(cell)
		if typedReservedPointer(current) || !m.valuesEqual(fromPointerWord[V](current), old) {
			return false
		}
		if atomic.CompareAndSwapPointer(cell, current, next) {
			return true
		}
	}
}

func (m *TypedMap[K, V]) replaceMatching(e *typedEntry[K], old V, next uint64) bool {
	for {
		current := e.val.Load()
		if typedReservedBits(current) || !m.valuesEqual(fromBits[V](current), old) {
			return false
		}
		if e.val.CompareAndSwap(current, next) {
			return true
		}
	}
}

func (m *TypedMap[K, V]) casWord(e *typedEntry[K], old, new V) bool {
	if m.isIface() {
		return atomic.CompareAndSwapPointer(e.ptrCell(), ifaceData(old), ifaceData(new))
	}
	if m.valPtr {
		return atomic.CompareAndSwapPointer(e.ptrCell(), toPointerWord(old), toPointerWord(new))
	}
	return e.val.CompareAndSwap(toBits(old), toBits(new))
}

func (m *TypedMap[K, V]) sealWordIf(e *typedEntry[K], old V) bool {
	if m.isIface() {
		return atomic.CompareAndSwapPointer(e.ptrCell(), ifaceData(old), typedSealPointer())
	}
	if m.valPtr {
		return atomic.CompareAndSwapPointer(e.ptrCell(), toPointerWord(old), typedSealPointer())
	}
	return e.val.CompareAndSwap(toBits(old), typedSealBits)
}

func (m *TypedMap[K, V]) killValueIf(e *typedEntry[K], old V) bool {
	if m.bitwiseEqual {
		return e.val.CompareAndSwap(toBits(old), typedDeadBits)
	}
	return m.replaceMatching(e, old, typedDeadBits)
}
