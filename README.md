# alosmap

A high-performance concurrent map for Go with string and int64 keys, reads that do not
take a lock in the common case, per-entry TTL, hit-limited entries, and automatic or
manual cleanup — plus a generic `TypedMap[K, V]` whose updates do not allocate for
values up to 64 bytes, and an adjustable insert batch size (`Prealloc`).

```bash
go get github.com/guno1928/alosmap
```

## Test Suite

`testall_cases_test.go` holds the large registered case list for the package. `typedmap_cases_test.go` adds
300 `TypedMap[K, V]` cases (IDs 301–600) covering round-trips across key/value types,
delete/probe-chain integrity, `Range`/`Len`, pointer identity, `Prealloc`, table growth, tombstone
reuse, and concurrent torn-read stress, and `typedmap_ext_cases_test.go` adds 200 more (IDs 601–800)
for the full lifecycle/atomic API — `LoadOrStore`, `Swap`, `CompareAndSwap`/`CompareAndDelete`,
`Has`/`Peek`/`Get`, TTL- and hit-limited stores, `Snapshot`, `RangePar`, `Clear`, `Stats`, and
background cleanup. Run the full registry through the `TestAllCases` harness with:

```bash
go test -run TestAllCases -count=1 -v
```

Run the package tests with:

```bash
go test -count=1 .
```

`benchmarks/` and `fairbenchmark/` are separate modules; run them from their own
folders (see [Performance](#performance)). The public repository ships the
`TestAllCases` registry and `typedmap_ext_test.go`; the larger suite below is the
maintainer's local test set.

Latest run (2026-11-24/25, Linux 7.2.5, Go 1.26, Intel Xeon E3-1270 v6, 4 cores /
8 threads), the same machine as the [Performance](#performance) numbers, on the code in
this release:

- `TestAllCases`: `775/775` cases passed (275 core + 500 `TypedMap` cases)
- Full package suite (443 top-level tests): passes, also with `GOARCH=386` and with
  `-gcflags=all=-d=checkptr` (unsafe pointer arithmetic checked at run time)
- Race detector: the **whole package** passes under `go test -race` with no reports; the
  concurrency, linearizability, TTL, delete, entry-reuse and Range tests also pass at
  1, 4, 8 and 16 CPUs. No source file is selected by a `race` build tag, so the detector
  checks the same code a normal build ships
- Stress runs, no failures: the TTL renew and revive tests 600 times each, the
  entry-reuse tests 600 times, and the exact shared `WithMaxSize` budget under an insert
  storm 50 times
- Memory-integrity runs on the map's store, delete, TTL, Range, scan and cleanup tests:
  - they pass with `GODEBUG=clobberfree=1` (the garbage collector overwrites freed
    memory, so a value the map lost track of would read back as garbage), with `GOGC=1`
    (near-continuous collection) and with `GODEBUG=gccheckmark=1`
  - 90 seconds of native fuzzing (`FuzzTypedMem`, 245 420 executions) that replays
    random operation sequences against a plain Go map as the model: no failures
  - MemorySanitizer (`-msan`): they pass
  - AddressSanitizer (`-asan`): no AddressSanitizer reports; the two tests that assert
    zero allocations per call are skipped, because its instrumentation moves values to
    the heap
- `go vet` is clean for amd64, arm64 and 386
- `TestCapClockEvictsLeastRecentlyWritten`, a statistical check of eviction order with a
  pass threshold, was left out of the long runs because heavy machine load can push it
  under the threshold; run on its own it passed 30 of 30 times
- tmap's conformance tests: `TypedMap` passes all 8 it is wired into, also under
  `-race` — see
  [tmap's conformance tests](#tmaps-conformance-tests)

## Key Types

All `Map` methods accept a `Key` value. Use `S()` for string keys and `I()` for int64
keys. (`TypedMap` takes its own key type `K` directly.)

```go
store := alosmap.New()
defer store.Close()

store.Store(alosmap.S("name"), "alice")
store.Store(alosmap.I(42), "answer")

name, _ := store.Load(alosmap.S("name"))
answer, _ := store.Load(alosmap.I(42))

fmt.Println(name, answer) // alice answer
```

`S()` and `I()` are zero-allocation value constructors passed on the stack.

## Typed Map — `TypedMap[K, V]`

The `Map` above stores values as `any`, so a non-pointer value is usually boxed onto the
heap when you pass it in. When the value type is fixed, `TypedMap[K, V]` stores `V`
**inline** — no interface boxing, no allocation when updating values up to 64 bytes,
and `Load` returns `V` directly with no type assertion. Reads and plain updates of
existing keys are normally lock-free; inserting a new key, deleting one (except in the
inline integer-key layout), updating a key that carries a TTL or hit budget, and every
`Compute` take a short per-shard lock. It is a separate type, so the existing `Map`/`New`/`Store`/`Load`
API is untouched.

```go
users := alosmap.NewTyped[string, int64]()
users.Store("u:42", 1000)       // inserts batch 8 entries per allocation
n, ok := users.Load("u:42")     // n is int64, no assertion
fmt.Println(n, ok)
users.Delete("u:42")
```

`TypedMap` has the full `Map` API — beyond the basics above it has `LoadOrStore`,
`Swap`, `CompareAndSwap`/`CompareAndDelete`, `Compute` (atomic read-modify-write) plus
`ComputeWithOptions` and `ComputeKeepTTL`, `Has`/`Peek`/`Get`, TTL- and hit-limited
stores (`StoreWithTTL`, `StoreWithHits`, `StoreWithTTLAndHits`, …), `Snapshot`,
`RangePar`, `Clear`, `CleanupNow`, and `Stats`. Plain `Load`, and `Store` updates of
values up to 64 bytes, do not allocate. TTL entries keep their deadline inline in the
entry, so refreshing a TTL key with the same or a later deadline allocates nothing;
giving a permanent key a TTL or shortening a TTL takes a new entry from the shard's
batch, and hit-limited entries allocate a small metadata record. See
[TTL entries](#ttl-entries) for how expiry works and [TypedMap Methods](#typedmap-methods)
for the full list.

Measured head-to-head, string keys and `int64` values on the machine in
[Performance](#performance) (median of 5, `-benchtime=90ms`; throughput in brackets;
the 1-goroutine rows are `BenchmarkAlos_AnyVsTyped`, the 8-goroutine rows the parallel
`BenchmarkX_*` write and read rows):

| Operation | `any` Map | `TypedMap[K,V]` | Speedup |
|---|---:|---:|---:|
| Store (update), 1 goroutine | 46.2 ns (21.6 M/s) | **17.3 ns (57.8 M/s)** | 2.67× |
| Load, 1 goroutine | 16.9 ns (59.3 M/s) | **12.4 ns (80.3 M/s)** | 1.35× |
| Store (update), 8 goroutines | 10.9 ns (91.5 M/s) | **4.08 ns (245 M/s)** | 2.68× |
| Load, 8 goroutines | 3.96 ns (252 M/s) | **2.99 ns (334 M/s)** | 1.32× |

When `K` is one of the built-in 8-byte integer types (`int64`, `uint64`, and
`int`/`uint`/`uintptr` on 64-bit platforms; a named type such as `type ID int64` does
not qualify), `V` is pointer-free and at most 8 bytes, and the map has no `WithMaxSize`,
keys and values are stored directly in the table: inserts allocate nothing per key, and
deletes normally take no lock. A deleted key's slot is reclaimed the next time its
shard's table is rebuilt (on growth, once enough deletes pile up, or on `CleanupNow`),
so a map with heavy delete/insert turnover of distinct keys keeps extra table headroom.
The first TTL store switches every shard of that map to the pointer-per-entry layout
with an inline deadline (see [TTL entries](#ttl-entries)), and a shard that has ever
held a hit-limited entry stays in the pointer-per-entry layout.

`V` can be any type. How it is stored depends on its size:

- **Pointer-free values up to 8 bytes** (`int64`, `float64`, small structs) and
  **single pointers** (pointers, maps, channels, funcs) live in one atomic word.
- **Other values up to 64 bytes** (`string`, slices, structs and arrays) are stored
  inline in the entry; updating an existing key does not allocate.
- **Interface values** (`any`, `error`, …) keep a type word and a data word in the
  entry: an update with the same dynamic type is one atomic swap, and one that changes
  the dynamic type installs a new entry under the shard lock.
- **Values over 64 bytes** are kept in an immutable heap copy that every update
  replaces, so each update allocates once. Storing a pointer instead avoids that:

```go
type User struct { Name string; Age int }
m := alosmap.NewTyped[string, *User]()
m.Store("u:42", &User{Name: "Ann", Age: 30})
u, _ := m.Load("u:42")          // u is *User
fmt.Println(u.Name)
```

`CompareAndSwap` and `CompareAndDelete` panic when `V` is not comparable (for example
a slice, or a struct that holds one).

Because each `TypedMap` is bound to one value type, "a different pool per struct type" is
simply one map per type, each with its own prealloc depth (`Company` and `Car` are
structs like `User`):

```go
users     := alosmap.NewTyped[string, *User]().Prealloc(256)
companies := alosmap.NewTyped[string, *Company]().Prealloc(128)
cars      := alosmap.NewTyped[string, *Car]()        // no pool
```

## Prealloc — chunked node allocation

Both maps allocate entry storage in **chunks** rather than one node per insert: each
shard hands out entries from its current chunk and allocates the next one only when it is
used up. By default a chunk holds 8 entries; `Prealloc(chunk)` sets a larger limit. A
shard's first chunk is the smaller of `chunk` and its share of the map's capacity (at
least 16 entries), and later chunks grow with the shard up to `chunk` entries, so a
large `chunk` does not reserve memory a small map won't use.

```go
// Typed map — fluent:
typed := alosmap.NewTyped[string, int64]().Prealloc(256)

// Any map — Builder or option:
built := alosmap.NewBuilder().Capacity(10_000).Prealloc(256).Build()
opted := alosmap.New(alosmap.WithCapacity(10_000), alosmap.WithPrealloc(256))
```

`WithPrealloc` works with `New`, `NewTyped` and `NewTypedSized`; on a `TypedMap` it is
the same as calling `Prealloc` after construction.

Insert throughput vs every other map (single-goroutine fill of 8 192 fresh keys,
`BenchmarkX_Insert`):

| Map | ns/op | ops/sec | B/op | allocs/op |
|---|---:|---:|---:|---:|
| map + RWMutex | **43.0** | **23.3 M/s** | 0 | 0 |
| tmap | 48.9 | 20.4 M/s | 0 | 0 |
| alosmap Typed + `Prealloc(1024)` | 77.2 | 12.9 M/s | 31 | 0 |
| xsync | 77.3 | 12.9 M/s | 24 | 1 |
| alosmap **Typed** | 80.8 | 12.4 M/s | 24 | 0 |
| alosmap (any) + `WithPrealloc(8192)` | 117 | 8.54 M/s | 71 | 1 |
| alosmap (any) | 119 | 8.42 M/s | 57 | 1 |
| cmap | 125 | 7.99 M/s | 105 | 0 |
| sync.Map | 220 | 4.54 M/s | 134 | 3 |

On a raw single-thread fill `map + RWMutex` (which has zero contention here) is
fastest, then tmap; `Typed` with `Prealloc(1024)` (77.2 ns) is level with xsync
(77.3 ns), and plain `Typed` follows at 80.8 ns. `Typed` reports 0 allocs/op even
without `Prealloc` because it batches 8 entries per allocation by default (one
allocation per 8 inserts rounds down to 0); allocs/op is as `go test` reports it
(rounded down).

`map + sync.RWMutex` wins *uncontended single-thread* insert, but it has no
sharding and **slows down sharply under concurrent writes** (99.0 ns vs the typed
map's 4.08 ns in the parallel write benchmark). The sharded maps trade a little
single-thread insert speed for scaling across cores.

**Choosing the chunk size** — you pick it (10, 128, 256, 1000, …):

- Bigger chunk → fewer allocations once a shard has grown; best for insert-heavy /
  long-lived maps. The first chunk is capped at the shard's share of capacity either way.
- Smaller chunk → less memory per chunk, allocates more often.
- A chunk's memory is held until **every** entry in it is gone, so for heavy
  insert+delete churn of distinct keys keep it moderate. **256 is a good default.**

Both maps batch 8 entries per allocation by default, so a plain map already avoids one
`mallocgc` per insert. `Prealloc(n)` raises the batch size; `Prealloc(1)` goes back to
one allocation per entry, which lets each deleted entry be freed on its own.

Prealloc speeds up the **insert** path; reads and in-place updates are unaffected (the
typed map updates values up to 64 bytes with zero allocations regardless). On the `any`
map, a larger batch cuts node allocations further, but value boxing remains: string keys
of 1–16 bytes are copied into the entry, and longer keys are cloned separately — so the
win is largest with `int64` or short keys and especially with `TypedMap`.

## What alosmap supports — and what it doesn't

This section lists what each map in the [Performance](#performance) comparison can do,
including the trade-offs alosmap makes. Everything in it was checked
against the code: alosmap's own source, and the source and doc comments of `sync.Map`
(Go 1.26.0), xsync v4.5.0, tmap v0.5.0 and concurrent-map (cmap) v2.0.1. "DIY" means
the plain-map pattern can do it because you write the code yourself under the lock.

### Feature matrix

| | alosmap `TypedMap` | alosmap `Map` | `sync.Map` | xsync | tmap | cmap | `map` + `RWMutex` |
|---|---|---|---|---|---|---|---|
| Typed API, no `any` boxing | yes | no — values are `any` | no — keys and values are `any` | yes | yes | yes | yes |
| Key types | any `comparable` | `string` or `int64` only, via `S()` / `I()` | any comparable | any `comparable` | any `comparable` | `string` (`New`), `fmt.Stringer` (`NewStringer`), or any `comparable` with your own shard function | any `comparable` |
| Value types | any; values over 64 bytes allocate on every update | any (boxed) | any (boxed) | any | any; pointer-free values ≤ 64 bytes inline only with `WithFlatValues` | any | any |
| Reads take a lock | no, except a read that lands on an entry a writer is replacing or removing at that instant, which retries a few times and then waits for that shard's lock | same as `TypedMap` | no | no | no shard mutex; its docs say a preempted writer can stall a same-slot reader | per-shard `RLock` | `RLock` |
| Writes | updating an existing key is lock-free; inserts, deletes (except on integer-key maps in the inline layout), every TTL or hit-limited write and every `Compute` take a per-shard lock | updating an existing key with a value of the same type is lock-free; inserts, deletes, type-changing updates, TTL or hit-limited writes, writes through a value cloner and every `Compute` take a per-shard lock | per-node lock (hash trie) | per-bucket mutex | per-shard mutex | per-shard `Lock` | one global `Lock` |
| Per-entry TTL (each key its own lifetime) | yes — `StoreWithTTL` and options variants | yes | no | no | no | no | DIY |
| Map-wide TTL (one lifetime for every key) | no — pass the TTL on each write | no | no | no | yes — `WithTTL` / `WithTTLTicks` | no | DIY |
| When an expired key disappears | never before its TTL; reads stop returning it about 1 ms late (cached clock; later while the CPU is saturated) | same | — | — | never before its TTL; after that, when a janitor pass runs ("expiry may be later", no upper bound in its docs) | — | DIY |
| Hit-limited entries (read budget) | yes — `StoreWithHits` | yes | no | no | no | no | DIY |
| Size cap with eviction | yes — `WithMaxSize`, per shard, evicts expired first, then the least recently written of a small sample | yes — `WithMaxSize`, one exact cap for the whole map, same eviction order | no | no | yes — `WithMaxSize`, per shard, by write recency | no | DIY |
| Custom clock | yes — `WithClock` (nanoseconds) | yes | no | no | yes — `WithClock` (ticks, needs `WithTTLTicks`) | no | DIY |
| `Compute` (atomic read-modify-write) | yes — `fn` runs under the shard lock, so `Compute` calls on one key never overlap; a plain `Store` racing the key makes `fn` run again; `ComputeWithOptions` sets a TTL or hit budget, `ComputeKeepTTL` keeps the current ones | yes — same as `TypedMap` | no | yes | yes, plus an in-place `Update` | `Upsert` (callback under the shard lock) | DIY |
| `LoadOrCompute` (lazy value) | no | no | no | yes | yes | no | DIY |
| `Swap` | yes | yes | yes | yes — `LoadAndStore` | yes | no | DIY |
| `CompareAndSwap` / `CompareAndDelete` | yes — the methods panic if `V` is not comparable; the package functions require comparable `V` at compile time | yes (custom equality via `MapEqualer`) | yes | no — use `Compute` | yes — package functions, need comparable `V` | conditional delete only (`RemoveCb`) | DIY |
| Load-and-delete | yes — `Delete` returns the old value | yes | yes | yes | yes | yes — `Pop` | DIY |
| Element count | `Len` (expired entries count until cleanup) | `Len` | no | `Size` | `Len` (expired entries count until swept) | `Count` | `len` |
| Range while writing | yes, not a snapshot | yes | yes | yes | yes, not a snapshot | yes (channels, `IterCb`) | blocks writers |
| Parallel Range | yes — `RangePar` | yes | no | no | no | no | DIY |
| Range-over-func iterator (`All()`) | no | no | no | yes | yes | no | yes (built-in `range`) |
| Copy out all entries | `Snapshot` — a Range into a slice, **not** a point-in-time snapshot | same | no | no | no | `Items`, `Keys` | DIY |
| `Clear` | yes | yes | yes | yes | yes | yes | `clear` |
| Presize | `WithCapacity`, `NewTypedSized` | `WithCapacity` | no | `WithPresize` | `WithPresize` | no | `make(map, n)` |
| JSON marshalling | no | no | no | no | no | yes | yes (`encoding/json`) |
| Background goroutines | turbo's clock goroutine from import; a per-map cleaner once TTL or hit-limited entries are used (`Close` or `WithoutCleanup` stops it) | turbo's clock goroutine from import; a cleaner per key kind once TTL or hit-limited entries are used (`Close` or `WithoutCleanup` stops it) | none | none | a janitor when TTL is on (`Close` stops it) | none | none |

### Design choices and trade-offs

alosmap makes a few deliberate choices to keep reads fast and expiry exact. Each item
below says what the choice gives you, what it costs, and what to use when it doesn't fit.

**Left out of the API, with the alternative**

- **No `All()` iterator or `LoadOrCompute`.** `Range` (or `RangePar` for a parallel
  scan) covers iteration, and `LoadOrStore` or `Compute` cover lazy initialization.
- **No map-wide default TTL.** Each key carries its own lifetime, passed with the write
  that sets it (`StoreWithTTL` and the `…WithOptions` variants), so keys in one map can
  live for different lengths of time.
- **The `any`-valued `Map` takes `string` and `int64` keys** through `S()` and `I()`. A
  `uint64` fits through `I(int64(u))`; for any other `comparable` key type, use
  `TypedMap`.

**Semantics worth knowing**

- **`Compute` holds the shard lock while `fn` runs.** `Compute`, `ComputeWithOptions`
  and `ComputeKeepTTL` calls on the same key never overlap, and `fn` runs once per call
  when only those methods write the key, so a callback with side effects (a token
  bucket, a "first caller wins" flag) is safe. Plain writes such as `Store`, `Swap`,
  `CompareAndSwap` and lock-free deletes don't wait for that lock; if one changes the
  key while `fn` runs, `fn` runs again on the new value. `fn` must not call the same
  map, or it can deadlock. The lock costs speed: see
  [Atomic read-modify-write](#atomic-read-modify-write-benchmarkcomputeinc-benchmarkratelimit).
- **A plain write makes a key permanent.** `Store`, `Swap`, `CompareAndSwap` and
  `Compute` on a key that has a TTL or hit budget replace those limits. To keep limits,
  pass them again with the `…WithOptions` write; on `TypedMap`, `ComputeWithOptions` sets
  new limits and `ComputeKeepTTL` keeps the current ones.
- **`Snapshot` copies the map with `Range`.** Under concurrent writes it shows each key
  as it was when visited rather than the whole map at one instant, the same as `Range`
  on `sync.Map`, xsync and tmap.
- **`Len` is a cheap counter.** Entries whose TTL or hit budget has run out stay counted
  until the cleaner, `CleanupNow`, an eviction or a write to that key removes them;
  `Load`, `Has`, `Range` and `Snapshot` already hide them. Call `CleanupNow` first when
  you need an exact count.
- **`CompareAndSwap` and `CompareAndDelete` need comparable values.** The `TypedMap`
  methods panic when `V` is not comparable (a slice, or a struct holding one); the
  package functions `CompareAndSwap(m, …)` and `CompareAndDelete(m, …)` catch that at
  compile time. With an interface `V` such as `any`, a value whose dynamic type cannot be
  compared never matches, while a comparable struct `V` whose interface field holds an
  incomparable value still panics, as `==` does.
- **Reads almost never wait.** A read that lands on an entry at the exact moment it is
  being replaced or removed (by a delete, a TTL or hit-limited write, a type-changing
  write on `Map`, `Clear`, a cleanup pass, or the map's first TTL write) retries a few
  times and then waits briefly for that shard's lock. Every other read is lock-free.
- **Value cloning needs interface values.** `WithValueCloner` works on a `Map` and on a
  `TypedMap` whose value type is an interface such as `any`; `NewTyped` panics if it is
  given a cloner for a concrete value type, because such a map stores copies and has no
  cloning step. `NewTypedSized` uses its own capacity and shard-count arguments in place
  of `WithCapacity` and `WithShardCount`.

**Costs, and what they buy**

- **Expiry is never early.** A TTL write reads the exact clock and takes the shard lock,
  so a key can never disappear before its deadline, and reads stop returning it about
  1 ms after (turbo's cached clock, see [TTL entries](#ttl-entries) for the
  saturated-CPU case). The cost is TTL write throughput: tmap's
  map-wide TTL, which removes expired keys on a later janitor pass, is faster on TTL
  update and churn workloads (see [TTL entries vs tmap](#ttl-entries-vs-tmap)).
  Re-storing a key's current value with an equal or later deadline skips the lock; a
  plain `Store` to a key that currently has a TTL takes it.
- **TTL support switches the map to a timed layout on first use.** The first TTL write
  gives every entry an 8-byte deadline, and an integer-keyed `TypedMap` leaves its
  inline layout, so permanent keys in that map get somewhat slower and larger too. Maps
  that never use TTL never pay for it; keep hot permanent keys in a separate map from
  TTL keys.
- **In a `TypedMap`, values up to 64 bytes are stored inline; larger ones allocate on
  every update.** Store a pointer for large values (see
  [Recommended Pattern](#recommended-pattern-store-a-pointer-once-then-mutate-the-fields)).
  Hit-limited entries allocate a small metadata record, and on `Map` a value cloner adds
  a shard lock and a metadata record to every write.
- **`WithMaxSize` evicts by write recency.** It evicts expired entries first, then the
  least recently written of a small sample; reads do not refresh a key. On `Map` the cap
  is one exact limit for the whole map. On `TypedMap` it is split per shard, so with
  uneven keys a shard can evict before the whole map is full and the usable total can be
  a little under the cap. A capped integer-keyed `TypedMap` does not use the inline
  layout, and each capped entry carries an 8-byte write stamp.
- **`Stats` walks the map.** It computes byte totals when called, so it is O(n); use
  `Len` for a cheap count.
- **Background goroutines are optional or stop themselves.** Importing alosmap starts
  turbo's clock goroutine. A map starts a cleaner only on its first TTL or hit-limited
  write (a `Map` can have one per key kind); it exits on its own once the map is
  unreachable, and `Close` or `WithoutCleanup` stops it. On more than one CPU,
  `Map.Range` over 4 096 or more entries uses up to `GOMAXPROCS`−1 short-lived helper
  goroutines to gather entries while the visitor runs on the calling goroutine, and
  `RangePar` runs the visitor on up to `GOMAXPROCS` goroutines by design.
- **Dependencies and runtime hooks.** The module depends on `github.com/zeebo/xxh3` and
  `github.com/guno1928/turbo`, and links `runtime.nanotime` (the exact clock for TTL
  writes) and `runtime.procPin`/`procUnpin` (per-CPU spare buffers used while
  updating multi-word values in place) through `go:linkname`. The Go runtime marks all three "Do not remove or
  change the type signature" ([go.dev/issue/67401](https://go.dev/issue/67401)).

### Where other maps are ahead

`TypedMap` is the fastest map in most rows of every suite in the
[Performance](#performance) section. The rows below are the ones where another map
leads, with the margins from the same machine and run.

- **Single-goroutine inserts into a fresh map.** `map + RWMutex` (43.0 ns) and tmap
  (48.9 ns) lead the headline insert row (`TypedMap` 80.8 ns). Filling a growing map on
  one CPU, `map + RWMutex` leads the fair suite with `int64` values (113 vs 138 ns per
  key), and tmap or the mutex-guarded map lead 4 of the 6 single-goroutine Insert rows
  of tmap's suite.
- **Churn of distinct keys** (insert then delete). At 8 goroutines xsync leads the
  fair suite (84.9 vs 95.9 ns with `int64` values, 102 vs 123 ns with pointers) and the
  Churn row of every value type in tmap's suite. At 1 goroutine `map + RWMutex` leads
  the fair suite and the mutex-guarded map leads 5 of the 6 Churn rows of tmap's suite.
- **Some reads and first-time `LoadOrStore`.** In tmap's suite at 8 goroutines xsync
  leads Zipf reads for every value type except `int64` (a tie), uniform reads for the
  by-value types, and `LoadOrStore` of new keys for every type; tmap leads lookups of
  missing keys for every type except `int64`.
- **Values wider than one word on one goroutine.** With `string`, 48-byte and 152-byte
  structs stored by value, `TypedMap` is fastest in 7, 6 and 3 of the 13 single-goroutine
  workloads of tmap's suite.
- **Values over 64 bytes allocate on every update.** On one goroutine the mutex-guarded
  map updates a 152-byte struct 1.9× faster in tmap's suite (118 vs 219 ns) and stores
  one to a hot key 2.2× faster (41.9 vs 94.1 ns). Storing a pointer avoids this.
- **Many goroutines writing one `string`-valued key:** the mutex-guarded map leads
  (77.6 vs 103 ns for `TypedMap`).
- **TTL churn and fills against tmap.** Delete-and-reinsert with a TTL is 1.15–1.41×
  slower at 8 threads and up to 1.23× slower at 1 thread, and filling a presized map is
  1.5–2.2× slower at 8 threads and 1.4–1.9× at 1. At 1 thread tmap also leads TTL
  updates with `int` keys (1.09–1.19×).
- **Memory.** cmap holds the least after heavy churn in the fair suite (61.2 vs
  73.6 B for `TypedMap`); with `int64` values in tmap's suite cmap, tmap and the mutex
  maps hold 0.4–1.1 B less per entry (35.4–36.1 vs 36.5 B), and with 152-byte values
  stored by value xsync holds the least (208.5 vs 216.0 B).
- **The `any`-valued `Map`** stores `any` values, so it trails `TypedMap` in most rows.
  Against the `any`-valued configurations of the other maps (fair suite, 8 goroutines)
  it leads updates, the mixed workloads, `LoadOrStore` and Range, and trails xsync on
  reads (1.09–1.18×), churn (1.30×) and growing inserts (1.15–1.49×); see
  [the `any` Map against `any`-valued maps](#the-any-map-against-any-valued-maps).

## Performance

Head-to-head against the maps Go developers actually reach for:

- **`sync.Map`** — the standard library's concurrent map.
- **`map[K]V` + `sync.RWMutex`** — the canonical "just lock it" pattern.
- **[`puzpuzpuz/xsync/v4`](https://github.com/puzpuzpuz/xsync) `Map`** (v4.5.0) —
  the modern lock-free-leaning generic concurrent map.
- **[`tumult1337/tmap`](https://gitlab.skybyte.cloud/tumult1337/tmap) `Map`** (v0.5.0) —
  a generic concurrent map with lock-free readers.
- **[`orcaman/concurrent-map/v2`](https://github.com/orcaman/concurrent-map)** (v2.0.1) —
  the classic sharded concurrent map (`cmap`).

tmap's own suite also runs a mutex-guarded `map` and a textbook sharded map; those
columns appear in its tables.

**Machine:** Intel Xeon E3-1270 v6 @ 3.80 GHz (4 cores / 8 threads, 8 MiB L3), Linux
7.2.5, Go 1.26.0. **Every number in this section comes from that one machine, in one
run on 2026-11-25**, at `-benchtime=90ms`, **median of 5 runs** (3 runs for the
single-goroutine pass of tmap's suite). Parallel benchmarks run 8 goroutines
(`GOMAXPROCS=8`) unless a table says 1.

**How to read the tables**

- **ns/op** — nanoseconds per operation, lower is better. In a parallel benchmark this is
  wall-clock time divided by the operations of *all* goroutines together.
- **ops/sec** — `1 000 000 000 / ns/op`, higher is better. In a parallel benchmark it is
  the combined throughput of all 8 goroutines; `334 M/s` means 334 million operations
  per second across the machine.
- **B/op, allocs/op** — heap bytes and allocations per operation, as `go test` reports
  them (rounded down).
- **Bold** — fastest in the row (or the fastest row in a per-map table). Two bold cells
  mean a tie.
- `alosmap` / `alosmap (any)` is the `any`-valued `Map`; **Typed** is `TypedMap[K, V]`.

What each map can and cannot do is in
[What alosmap supports — and what it doesn't](#what-alosmap-supports--and-what-it-doesnt).

The first three suites live **in this repo**, in the [`benchmarks/`](benchmarks/) and
[`fairbenchmark/`](fairbenchmark/) folders (separate modules, so the competitor
dependencies never touch the library). Reproduce them on your own hardware with:

```bash
cd benchmarks
go test -run='^$' -bench=. -benchmem -benchtime=90ms -count=5 -cpu=8
go test -run='^$' -bench='^Benchmark(X_|Alos_|TypedExt_)' -benchmem -benchtime=90ms -count=5 -cpu=1
```

```bash
cd fairbenchmark
go test -run='^$' -bench=. -benchmem -benchtime=90ms -count=5 -cpu=1,8
go test -run='TestMemoryFootprint|TestChurnFootprint' -v
```

[tmap's own suite](#tmaps-own-benchmark-suite) and the
[TTL comparison harness](#ttl-entries-vs-tmap) are not part of this repo.

### Headline scorecard

String keys, `int64` values, 8 192 keys, 8 goroutines (`benchmarks/`, `BenchmarkX_*`).

**Time per operation — ns/op, lower is better:**

| Workload | **Typed** | alosmap | tmap | xsync | sync.Map | cmap | map+RWMutex |
|---|---:|---:|---:|---:|---:|---:|---:|
| Read parallel | **2.99** | 3.96 | 5.22 | 3.44 | 6.61 | 13.8 | 44.4 |
| Write parallel | **4.08** | 10.9 | 15.7 | 21.8 | 52.3 | 36.5 | 99.0 |
| Mixed 90% read / 10% write | **3.43** | 5.06 | 6.25 | 5.72 | 11.6 | 41.8 | 64.2 |
| Mixed 50% read / 50% write | **3.91** | 7.70 | 10.5 | 13.2 | 29.4 | 52.6 | 65.1 |
| Delete 50% / Store 50% | **3.72** | 7.65 | 12.9 | 13.2 | 29.8 | 34.6 | 97.7 |
| HotKey read (one key) | **2.08** | 2.78 | 3.42 | 2.59 | 3.35 | 38.7 | 43.0 |
| Range 8 192 entries | **46.3 µs** | 52.2 µs | 62.5 µs | 104 µs | 189 µs | 87.4 µs | 85.9 µs |
| Insert, 1 goroutine | 80.8 | 119 | 48.9 | 77.3 | 220 | 125 | **43.0** |

**Throughput — operations per second, higher is better** (the same runs, shown as
`1e9 / ns/op`; the Range row counts entries visited per second):

| Workload | **Typed** | alosmap | tmap | xsync | sync.Map | cmap | map+RWMutex |
|---|---:|---:|---:|---:|---:|---:|---:|
| Read parallel | **334 M** | 252 M | 192 M | 291 M | 151 M | 72.2 M | 22.5 M |
| Write parallel | **245 M** | 91.5 M | 63.9 M | 45.9 M | 19.1 M | 27.4 M | 10.1 M |
| Mixed 90% read / 10% write | **291 M** | 198 M | 160 M | 175 M | 86.0 M | 23.9 M | 15.6 M |
| Mixed 50% read / 50% write | **256 M** | 130 M | 95.5 M | 75.8 M | 34.0 M | 19.0 M | 15.4 M |
| Delete 50% / Store 50% | **269 M** | 131 M | 77.7 M | 76.0 M | 33.5 M | 28.9 M | 10.2 M |
| HotKey read (one key) | **481 M** | 359 M | 293 M | 387 M | 298 M | 25.8 M | 23.2 M |
| Range (entries scanned) | **177 M** | 157 M | 131 M | 78.5 M | 43.3 M | 93.7 M | 95.3 M |
| Insert, 1 goroutine | 12.4 M | 8.42 M | 20.4 M | 12.9 M | 4.54 M | 7.99 M | **23.3 M** |

Honest reading of the numbers:

- **`Typed` is fastest in 7 of the 8 rows**, including Range (46.3 µs for 8 192
  entries, 1.35× faster than tmap).
- **Writes are its strongest category:** 4.08 ns per `Store`, about 245 million writes
  per second with zero allocations — 3.8× faster than tmap, 5.3× faster than xsync and
  12.8× faster than `sync.Map`.
- **Mixed read/write and Delete** go to `Typed` by 1.7×–3.5× over xsync and tmap.
- **Reads:** 2.99 ns (334 million reads per second) against 3.44 ns for xsync and
  5.22 ns for tmap. On a single hot key it reaches 2.08 ns — about 481 million reads
  per second.
- **The `any` map** is second in the write, 90/10, 50/50, delete and Range rows, and
  third in both read rows (behind `Typed` and xsync, ahead of tmap).
- **Single-goroutine insert is the row `Typed` does not win.** With no contention
  `map + RWMutex` is fastest (43.0 ns), then tmap (48.9 ns); `Typed` with
  `Prealloc(1024)` (77.2 ns) is level with xsync (77.3 ns), and plain `Typed` follows at
  80.8 ns. The full insert table is in the
  [Prealloc](#prealloc--chunked-node-allocation) section.
- **`map + sync.RWMutex`** — the "just lock it" default — is **15×–26× slower** than
  `Typed` on the parallel rows once 8 goroutines contend for it.

---

### Read benchmarks — parallel, string keys, 8 goroutines

| Map | ns/op | ops/sec | B/op | allocs/op |
|---|---:|---:|---:|---:|
| alosmap **Typed** | **2.99** | **334 M/s** | 0 | 0 |
| xsync | 3.44 | 291 M/s | 0 | 0 |
| alosmap (any) | 3.96 | 252 M/s | 0 | 0 |
| tmap | 5.22 | 192 M/s | 0 | 0 |
| sync.Map | 6.61 | 151 M/s | 0 | 0 |
| cmap | 13.8 | 72.2 M/s | 0 | 0 |
| map + RWMutex | 44.4 | 22.5 M/s | 0 | 0 |

#### HotKey read — every goroutine reads one shared key

| Map | ns/op | ops/sec | B/op | allocs/op |
|---|---:|---:|---:|---:|
| alosmap **Typed** | **2.08** | **481 M/s** | 0 | 0 |
| xsync | 2.59 | 387 M/s | 0 | 0 |
| alosmap (any) | 2.78 | 359 M/s | 0 | 0 |
| sync.Map | 3.35 | 298 M/s | 0 | 0 |
| tmap | 3.42 | 293 M/s | 0 | 0 |
| cmap | 38.7 | 25.8 M/s | 0 | 0 |
| map + RWMutex | 43.0 | 23.2 M/s | 0 | 0 |

The lock-free readers cluster at the top; every map that takes a lock per read (cmap,
`map + RWMutex`) is an order of magnitude behind.

---

### Write benchmarks — parallel, string keys, 8 goroutines

Every operation overwrites an existing key.

| Map | ns/op | ops/sec | B/op | allocs/op |
|---|---:|---:|---:|---:|
| alosmap **Typed** | **4.08** | **245 M/s** | 0 | 0 |
| alosmap (any) | 10.9 | 91.5 M/s | 7 | 0 |
| tmap | 15.7 | 63.9 M/s | 0 | 0 |
| xsync | 21.8 | 45.9 M/s | 24 | 1 |
| cmap | 36.5 | 27.4 M/s | 0 | 0 |
| sync.Map | 52.3 | 19.1 M/s | 71 | 2 |
| map + RWMutex | 99.0 | 10.1 M/s | 0 | 0 |

The typed map stores the value in an atomic word with **zero allocations** and no lock.
The `any` map is second.

---

### Mixed workload — 90% reads / 10% writes, parallel

| Map | ns/op | ops/sec | B/op | allocs/op |
|---|---:|---:|---:|---:|
| alosmap **Typed** | **3.43** | **291 M/s** | 0 | 0 |
| alosmap (any) | 5.06 | 198 M/s | 0 | 0 |
| xsync | 5.72 | 175 M/s | 2 | 0 |
| tmap | 6.25 | 160 M/s | 0 | 0 |
| sync.Map | 11.6 | 86.0 M/s | 7 | 0 |
| cmap | 41.8 | 23.9 M/s | 0 | 0 |
| map + RWMutex | 64.2 | 15.6 M/s | 0 | 0 |

### Mixed workload — 50% reads / 50% writes, parallel

| Map | ns/op | ops/sec | B/op | allocs/op |
|---|---:|---:|---:|---:|
| alosmap **Typed** | **3.91** | **256 M/s** | 0 | 0 |
| alosmap (any) | 7.70 | 130 M/s | 3 | 0 |
| tmap | 10.5 | 95.5 M/s | 0 | 0 |
| xsync | 13.2 | 75.8 M/s | 11 | 0 |
| sync.Map | 29.4 | 34.0 M/s | 35 | 1 |
| cmap | 52.6 | 19.0 M/s | 0 | 0 |
| map + RWMutex | 65.1 | 15.4 M/s | 0 | 0 |

### Delete — parallel, 50% delete / 50% store

| Map | ns/op | ops/sec | B/op | allocs/op |
|---|---:|---:|---:|---:|
| alosmap **Typed** | **3.72** | **269 M/s** | 0 | 0 |
| alosmap (any) | 7.65 | 131 M/s | 3 | 0 |
| tmap | 12.9 | 77.7 M/s | 0 | 0 |
| xsync | 13.2 | 76.0 M/s | 12 | 0 |
| sync.Map | 29.8 | 33.5 M/s | 35 | 1 |
| cmap | 34.6 | 28.9 M/s | 0 | 0 |
| map + RWMutex | 97.7 | 10.2 M/s | 0 | 0 |

---

### Range / iteration

The `any` map's Range calls the visitor on the calling goroutine. With 4 096 or more
live entries on more than one CPU, up to `GOMAXPROCS`−1 helper goroutines gather the
next shards' entries into slabs while the visitor runs, so scanning and visiting
overlap; smaller maps scan sequentially.

#### Range — 8 192 entries (full iteration)

| Map | µs per full scan | entries/sec | B/op | allocs/op |
|---|---:|---:|---:|---:|
| alosmap **Typed** | **46.3** | **177 M/s** | 0 | 0 |
| alosmap (any) | 52.2 | 157 M/s | 159 | 0 |
| tmap | 62.5 | 131 M/s | 0 | 0 |
| map + RWMutex | 85.9 | 95.3 M/s | 0 | 0 |
| cmap | 87.4 | 93.7 M/s | 0 | 0 |
| xsync | 104 | 78.5 M/s | 0 | 0 |
| sync.Map | 189 | 43.3 M/s | 0 | 0 |

`Typed` is fastest, 1.35× ahead of tmap, and allocates nothing; the `any` map is second.
Its small allocation is the helper hand-off, and it iterates **without ever blocking a
writer** — `map + RWMutex` holds its read lock for the whole scan.

#### Range while writing — one full Range with a concurrent writer

`TypedMap` is not included in this benchmark.

| Map | µs per full scan | entries/sec | B/op | allocs/op |
|---|---:|---:|---:|---:|
| tmap | **63.9** | **128 M/s** | 0 | 0 |
| alosmap (any) | 65.2 | 126 M/s | 7199 | 875 |
| map + RWMutex | 89.8 | 91.2 M/s | 0 | 0 |
| cmap | 95.9 | 85.4 M/s | 0 | 0 |
| xsync | 133 | 61.5 M/s | 41995 | 1749 |
| sync.Map | 220 | 37.2 M/s | 89187 | 3715 |

tmap is fastest here, 2% ahead of the `any` map. `map + RWMutex` and cmap get their
place by making the writer wait; the `any` map keeps writes flowing. The
allocations in this table come mostly from the concurrent writer boxing its values.

#### Parallel-visitor Range (`RangePar`)

For workloads where the visitor is safe to call concurrently, both maps expose
`RangePar(visitor)`: the visitor is invoked from up to `GOMAXPROCS` goroutines at once
that share the shards between them, with no slab hand-off. It is not benchmarked
head-to-head because the other maps don't offer a parallel-visitor Range; the
`TypedMap` timing is in the table below.

---

### Sequential operation latency

Single goroutine, 8 192 pre-loaded entries, `any` Map (`BenchmarkAlos_SequentialLatency`):

| Operation | String keys | ops/sec | Int64 keys | ops/sec |
|---|---:|---:|---:|---:|
| Load | 16.4 ns | 61.1 M/s | 11.0 ns | 91.0 M/s |
| Store (update) | 23.9 ns | 41.9 M/s | 20.1 ns | 49.9 M/s |
| Peek | 16.1 ns | 62.2 M/s | 10.7 ns | 93.4 M/s |
| Has | 16.0 ns | 62.4 M/s | 10.7 ns | 93.5 M/s |
| Swap | 24.3 ns | 41.1 M/s | 20.4 ns | 49.1 M/s |
| CompareAndSwap | 40.9 ns | 24.5 M/s | 33.8 ns | 29.6 M/s |
| Delete + re-Store | 146 ns | 6.87 M/s | 134 ns | 7.44 M/s |
| LoadOrStore (hit) | 16.5 ns | 60.6 M/s | 11.1 ns | 90.3 M/s |

Single goroutine, 8 192 pre-loaded entries, `TypedMap[string, int64]`
(`BenchmarkTypedExt_*`). `CompareAndDelete` includes re-storing the key; `Snapshot`,
`RangePar` and `Stats` cover all 8 192 entries per call; `Clear` excludes the refill.

| `TypedMap` operation | time/op | ops/sec | B/op | allocs/op |
|---|---:|---:|---:|---:|
| `LoadOrStore (hit)` | 15.4 ns | 64.7 M/s | 0 | 0 |
| `Swap` | 22.6 ns | 44.2 M/s | 0 | 0 |
| `CompareAndSwap` | 21.4 ns | 46.7 M/s | 0 | 0 |
| `CompareAndDelete` | 165 ns | 6.05 M/s | 23 | 0 |
| `Has` | 12.6 ns | 79.5 M/s | 0 | 0 |
| `Peek` | 12.0 ns | 83.3 M/s | 0 | 0 |
| `Get` | 12.2 ns | 81.8 M/s | 0 | 0 |
| `StoreWithTTL` | 82.4 ns | 12.1 M/s | 0 | 0 |
| `StoreWithHits` | 120 ns | 8.32 M/s | 48 | 1 |
| `StoreWithTTLAndHits` | 146 ns | 6.84 M/s | 48 | 1 |
| `Snapshot` | 115 µs | 8.72 K/s | 196608 | 1 |
| `RangePar` | 59.6 µs | 16.8 K/s | 144 | 4 |
| `Stats` | 58.1 µs | 17.2 K/s | 0 | 0 |
| `CleanupNow` | 1.41 µs | 709 K/s | 0 | 0 |
| `Clear` | 35.6 µs | 28.1 K/s | 147456 | 64 |

`StoreWithTTL` here refreshes keys that already exist. It allocates nothing, but it
takes the shard lock and reads the exact monotonic clock, which is why it costs about
6.5 times a plain read (see [TTL entries](#ttl-entries)).

---

### alosmap-only features

`any` Map write paths that carry TTL or hit-limit metadata, 8 goroutines
(`BenchmarkAlos_TTL`):

| Operation (`any` Map) | ns/op | ops/sec | B/op / allocs |
|---|---:|---:|---:|
| `StoreWithTTL` | 35.5 | 28.2 M/s | 8 B / 0 |
| `StoreWithHits` | 54.4 | 18.4 M/s | 72 B / 2 |
| `StoreWithTTLAndHits` | 58.8 | 17.0 M/s | 72 B / 2 |

These are 3–5× slower than a plain parallel `Store` (10.9 ns): TTL and hit-limited
writes take the shard lock, and hit-limited ones also allocate a metadata record for the
hit counter. `StoreWithTTL` is still faster than a plain `sync.Map.Store` (52.3 ns), for
an entry with TTL semantics that `sync.Map` doesn't offer.

---

### alosmap scaling

`any` Map, parallel reads, 8 goroutines.

#### Read parallel — varying shard count (8 192 keys)

| Shards | ns/op | ops/sec |
|---:|---:|---:|
| 1 | 3.49 | 286 M/s |
| 16 | 3.67 | 273 M/s |
| 64 | 3.88 | 258 M/s |
| 256 | 4.22 | 237 M/s |
| 1 024 | 4.70 | 213 M/s |

Read time rises slowly with the shard count: 3.49 ns with 1 shard, 3.88 ns with 64 and
4.22 ns with 256 (21% above 1 shard). More shards help concurrent inserts, deletes and
resizes, so by default both maps use 8 shards per `GOMAXPROCS` (rounded up to a power of
two, between 64 and 1 024); `WithMaxSize` can lower the count.

#### Read parallel — varying cardinality

| Entries | ns/op | ops/sec |
|---:|---:|---:|
| 64 | 3.32 | 301 M/s |
| 1 024 | 3.69 | 271 M/s |
| 16 384 | 4.44 | 225 M/s |
| 262 144 | 6.09 | 164 M/s |

Reads cost about 1.8× more at 262 144 entries than at 64 — cache-miss cost as the
map outgrows the CPU caches.

---

### Fair head-to-head (realistic Zipfian / churn / footprint)

A second, stricter suite in the separate `fairbenchmark/` module drives every map through one identical interface on realistic workloads — Zipfian hot-key skew, contended grow-from-empty, cache-style churn of distinct keys, and pointer values — and measures retained memory, the dimension throughput hides. String keys, 100 000 live entries for the read / update / mixed rows, a 10 000-entry working set for churn, 64 contended keys for LoadOrStore.

#### 8 goroutines — ns/op (lower is better)

| Workload | **Typed** | alosmap | tmap | xsync | sync.Map | cmap | map+RWMutex |
|---|---:|---:|---:|---:|---:|---:|---:|
| Read Zipf, int64 | 4.18 | 5.41 | 6.54 | **4.11** | 9.60 | 20.6 | 28.4 |
| Read Uniform, int64 | **10.2** | 18.6 | 15.6 | 10.6 | 35.2 | 18.9 | 32.9 |
| Read Zipf, \*ptr | **3.99** | 5.01 | 6.63 | 4.18 | 9.75 | 20.7 | 32.3 |
| Update Zipf, int64 | **9.44** | 12.5 | 35.4 | 59.4 | 97.1 | 71.0 | 113 |
| Update Zipf, \*ptr | **26.7** | 28.1 | 52.6 | 75.8 | 116 | 85.4 | 158 |
| Mixed 95% read | **4.88** | 6.03 | 7.44 | 6.49 | 13.6 | 58.2 | 91.4 |
| Mixed 50% read | **7.21** | 9.37 | 19.3 | 33.0 | 53.1 | 66.3 | 82.8 |
| LoadOrStore, int64 | **4.99** | 9.63 | 5.50 | 5.21 | 21.9 | 61.5 | 96.8 |
| Churn, int64 | 95.9 | 123 | 124 | **84.9** | 132 | 142 | 443 |
| Churn, \*ptr | 123 | 137 | 147 | **102** | 144 | 167 | 504 |

#### 8 goroutines — operations per second (higher is better)

| Workload | **Typed** | alosmap | tmap | xsync | sync.Map | cmap | map+RWMutex |
|---|---:|---:|---:|---:|---:|---:|---:|
| Read Zipf, int64 | 239 M | 185 M | 153 M | **244 M** | 104 M | 48.5 M | 35.1 M |
| Read Uniform, int64 | **98.3 M** | 53.9 M | 64.1 M | 94.7 M | 28.4 M | 53.0 M | 30.4 M |
| Read Zipf, \*ptr | **251 M** | 200 M | 151 M | 239 M | 103 M | 48.4 M | 31.0 M |
| Update Zipf, int64 | **106 M** | 80.3 M | 28.2 M | 16.8 M | 10.3 M | 14.1 M | 8.82 M |
| Update Zipf, \*ptr | **37.4 M** | 35.7 M | 19.0 M | 13.2 M | 8.59 M | 11.7 M | 6.33 M |
| Mixed 95% read | **205 M** | 166 M | 134 M | 154 M | 73.5 M | 17.2 M | 10.9 M |
| Mixed 50% read | **139 M** | 107 M | 51.9 M | 30.3 M | 18.8 M | 15.1 M | 12.1 M |
| LoadOrStore, int64 | **200 M** | 104 M | 182 M | 192 M | 45.7 M | 16.3 M | 10.3 M |
| Churn, int64 | 10.4 M | 8.10 M | 8.06 M | **11.8 M** | 7.60 M | 7.03 M | 2.26 M |
| Churn, \*ptr | 8.10 M | 7.30 M | 6.80 M | **9.77 M** | 6.95 M | 5.98 M | 1.99 M |

#### 8 goroutines — growth and iteration

InsertGrow fills an empty, unsized map with 100 000 distinct keys; Range scans 16 384 entries.

| Workload | **Typed** | alosmap | tmap | xsync | sync.Map | cmap | map+RWMutex |
|---|---:|---:|---:|---:|---:|---:|---:|
| InsertGrow, int64 (ns/key) | **55.3** | 99.8 | 99.8 | 58.3 | 87.7 | 84.7 | 173 |
| InsertGrow, int64 (keys/sec) | **18.1 M** | 10.0 M | 10.0 M | 17.2 M | 11.4 M | 11.8 M | 5.77 M |
| InsertGrow, \*ptr (ns/key) | **76.6** | 103 | 120 | 84.1 | 105 | 106 | 233 |
| InsertGrow, \*ptr (keys/sec) | **13.1 M** | 9.72 M | 8.31 M | 11.9 M | 9.55 M | 9.41 M | 4.28 M |
| Range, int64 (µs / scan) | **95.3** | 155 | 134 | 223 | 425 | 211 | 180 |
| Range, int64 (entries/sec) | **172 M** | 106 M | 122 M | 73.5 M | 38.6 M | 77.7 M | 91.0 M |
| Range, \*ptr (µs / scan) | **97.9** | 134 | 133 | 222 | 424 | 212 | 180 |
| Range, \*ptr (entries/sec) | **167 M** | 122 M | 124 M | 73.9 M | 38.6 M | 77.3 M | 91.1 M |

#### 1 goroutine — ns/op (lower is better)

| Workload | **Typed** | alosmap | tmap | xsync | sync.Map | cmap | map+RWMutex |
|---|---:|---:|---:|---:|---:|---:|---:|
| Read Zipf, int64 | **19.6** | 24.5 | 32.3 | 20.2 | 63.1 | 42.0 | 41.3 |
| Read Uniform, int64 | **56.4** | 95.0 | 85.4 | 57.4 | 260 | 68.5 | 63.5 |
| Read Zipf, \*ptr | **19.7** | 25.5 | 36.5 | 21.0 | 50.9 | 44.4 | 29.3 |
| Update Zipf, int64 | **25.7** | 39.7 | 52.8 | 85.6 | 280 | 53.8 | 54.9 |
| Update Zipf, \*ptr | **112** | 122 | 157 | 170 | 360 | 144 | 127 |
| Mixed 95% read | **20.9** | 26.4 | 34.7 | 24.0 | 75.5 | 44.0 | 43.0 |
| Mixed 50% read | **24.1** | 32.2 | 44.1 | 53.3 | 174 | 48.8 | 49.1 |
| LoadOrStore, int64 | **22.8** | 35.3 | 28.0 | 23.3 | 84.0 | 76.0 | 51.4 |
| Churn, int64 | 296 | 379 | 396 | 286 | 479 | 287 | **272** |
| Churn, \*ptr | 377 | 416 | 515 | 359 | 510 | 369 | **354** |

#### 1 goroutine — operations per second (higher is better)

| Workload | **Typed** | alosmap | tmap | xsync | sync.Map | cmap | map+RWMutex |
|---|---:|---:|---:|---:|---:|---:|---:|
| Read Zipf, int64 | **51.0 M** | 40.8 M | 31.0 M | 49.5 M | 15.8 M | 23.8 M | 24.2 M |
| Read Uniform, int64 | **17.7 M** | 10.5 M | 11.7 M | 17.4 M | 3.84 M | 14.6 M | 15.8 M |
| Read Zipf, \*ptr | **50.7 M** | 39.2 M | 27.4 M | 47.6 M | 19.6 M | 22.5 M | 34.1 M |
| Update Zipf, int64 | **38.9 M** | 25.2 M | 18.9 M | 11.7 M | 3.57 M | 18.6 M | 18.2 M |
| Update Zipf, \*ptr | **8.90 M** | 8.23 M | 6.38 M | 5.87 M | 2.77 M | 6.92 M | 7.87 M |
| Mixed 95% read | **47.8 M** | 37.9 M | 28.8 M | 41.7 M | 13.2 M | 22.8 M | 23.2 M |
| Mixed 50% read | **41.5 M** | 31.1 M | 22.7 M | 18.8 M | 5.74 M | 20.5 M | 20.4 M |
| LoadOrStore, int64 | **43.8 M** | 28.3 M | 35.7 M | 42.9 M | 11.9 M | 13.2 M | 19.5 M |
| Churn, int64 | 3.38 M | 2.64 M | 2.53 M | 3.49 M | 2.09 M | 3.48 M | **3.68 M** |
| Churn, \*ptr | 2.65 M | 2.40 M | 1.94 M | 2.78 M | 1.96 M | 2.71 M | **2.82 M** |

#### 1 goroutine — growth and iteration

| Workload | **Typed** | alosmap | tmap | xsync | sync.Map | cmap | map+RWMutex |
|---|---:|---:|---:|---:|---:|---:|---:|
| InsertGrow, int64 (ns/key) | 138 | 236 | 199 | 168 | 364 | 126 | **113** |
| InsertGrow, int64 (keys/sec) | 7.25 M | 4.24 M | 5.03 M | 5.96 M | 2.75 M | 7.91 M | **8.86 M** |
| InsertGrow, \*ptr (ns/key) | **230** | 283 | 278 | 254 | 427 | 251 | 241 |
| InsertGrow, \*ptr (keys/sec) | **4.34 M** | 3.54 M | 3.59 M | 3.94 M | 2.34 M | 3.99 M | 4.15 M |
| Range, int64 (µs / scan) | **94.5** | 166 | 133 | 221 | 424 | 211 | 180 |
| Range, int64 (entries/sec) | **173 M** | 98.9 M | 123 M | 74.1 M | 38.6 M | 77.6 M | 90.9 M |
| Range, \*ptr (µs / scan) | **95.6** | 140 | 132 | 220 | 423 | 212 | 179 |
| Range, \*ptr (entries/sec) | **171 M** | 117 M | 124 M | 74.6 M | 38.7 M | 77.4 M | 91.6 M |

Reading the fair suite:

- **8 goroutines:** `Typed` is first in 11 of the 14 workloads — every update, mixed,
  LoadOrStore, InsertGrow and Range row, the uniform read and the pointer Zipf read.
  xsync takes both churn rows (84.9 vs 95.9 ns with `int64` values, 102 vs 123 ns with
  pointer values) and the `int64` Zipf read by 2% (4.11 vs 4.18 ns).
- **1 goroutine:** `Typed` is first in 11 of the 14 workloads. With no contention
  `map + RWMutex` takes both churn rows (272 vs 296 ns and 354 vs 377 ns, with xsync and
  cmap also ahead of `Typed`) and the `int64` InsertGrow (113 vs 138 ns per key, with
  cmap second at 126 ns).
- **The `any` map** is second on both update rows and both mixed rows at 8 goroutines,
  and third on churn behind xsync and `Typed`. Those columns compare it with the typed
  versions of the other maps; the next table compares like with like.

#### The `any` Map against `any`-valued maps

The same workloads, with every other map also storing `any` values (`xsync.Map[string,
any]`, `tmap.Map[string, any]`, `cmap.ConcurrentMap[string, any]` and
`map[string]any` + `RWMutex`, from `fairbenchmark/typedany_test.go`; `sync.Map` is
`any`-valued already). Range is µs per scan of 16 384 entries.

8 goroutines — ns/op unless marked (lower is better):

| Workload | alosmap (any) | xsync | tmap | cmap | map+RWMutex | sync.Map |
|---|---:|---:|---:|---:|---:|---:|
| Read Zipf, int64 | 5.41 | **4.82** | 7.72 | 20.8 | 32.4 | 9.60 |
| Read Uniform, int64 | 18.6 | **15.8** | 24.9 | 22.3 | 30.2 | 35.2 |
| Read Zipf, \*ptr | 5.01 | **4.57** | 7.51 | 21.2 | 28.9 | 9.75 |
| Update Zipf, int64 | **12.5** | 62.3 | 64.7 | 75.1 | 118 | 97.1 |
| Update Zipf, \*ptr | **28.1** | 75.3 | 77.0 | 84.0 | 165 | 116 |
| Mixed 95% read | **6.03** | 7.35 | 10.3 | 61.0 | 90.2 | 13.6 |
| Mixed 50% read | **9.37** | 35.0 | 36.4 | 71.4 | 90.1 | 53.1 |
| LoadOrStore, int64 | **9.63** | 9.86 | 10.8 | 69.0 | 96.0 | 21.9 |
| Churn, int64 | 123 | **94.6** | 151 | 149 | 482 | 132 |
| Churn, \*ptr | 137 | **105** | 160 | 168 | 495 | 144 |
| InsertGrow, int64 (ns/key) | 99.8 | **67.0** | 120 | 105 | 203 | 87.7 |
| InsertGrow, \*ptr (ns/key) | 103 | **89.5** | 134 | 113 | 257 | 105 |
| Range, int64 (µs / scan) | **155** | 304 | 227 | 233 | 211 | 425 |
| Range, \*ptr (µs / scan) | **134** | 264 | 189 | 218 | 190 | 424 |

1 goroutine — ns/op unless marked (lower is better):

| Workload | alosmap (any) | xsync | tmap | cmap | map+RWMutex | sync.Map |
|---|---:|---:|---:|---:|---:|---:|
| Read Zipf, int64 | 24.5 | **24.1** | 39.0 | 46.6 | 44.0 | 63.1 |
| Read Uniform, int64 | 95.0 | **85.9** | 140 | 95.2 | 91.0 | 260 |
| Read Zipf, \*ptr | 25.5 | **22.3** | 38.5 | 43.7 | 42.3 | 50.9 |
| Update Zipf, int64 | **39.7** | 99.6 | 115 | 67.9 | 58.1 | 280 |
| Update Zipf, \*ptr | 122 | 178 | 202 | 145 | **121** | 360 |
| Mixed 95% read | **26.4** | 28.2 | 49.9 | 49.4 | 46.4 | 75.5 |
| Mixed 50% read | **32.2** | 66.2 | 80.3 | 59.8 | 53.0 | 174 |
| LoadOrStore, int64 | **35.3** | 38.5 | 41.2 | 90.3 | 51.4 | 84.0 |
| Churn, int64 | 379 | 314 | 520 | 323 | **310** | 479 |
| Churn, \*ptr | 416 | 361 | 578 | 368 | **348** | 510 |
| InsertGrow, int64 (ns/key) | 236 | **190** | 293 | 237 | 218 | 364 |
| InsertGrow, \*ptr (ns/key) | 283 | 289 | 316 | 266 | **248** | 427 |
| Range, int64 (µs / scan) | **166** | 294 | 226 | 233 | 206 | 424 |
| Range, \*ptr (µs / scan) | **140** | 264 | 187 | 237 | 187 | 423 |

At 8 goroutines the `any` Map is first in 7 of the 14 workloads: both updates (5.0× and
2.7× ahead of xsync), both mixed rows, LoadOrStore and both Range rows (1.4× ahead of the
next map). xsync leads the reads (by 1.09–1.18×), churn (1.30×) and InsertGrow
(1.15–1.49×). At 1 goroutine the `any` Map is first in 6 of the 14; xsync leads the
reads and the `int64` InsertGrow, and `map + RWMutex` leads churn, the pointer update
(121 vs 122 ns) and the pointer InsertGrow.


#### Integer keys

`int` keys, `int64` values (`BenchmarkInt_*`) — the layout where `TypedMap` stores keys
and values directly in its table. Each cell is time per operation · throughput. The
CPUs column is the `-cpu` setting; the InsertGrow rows always insert from 8 goroutines
and report the time for the whole fill.

| Workload | CPUs | **Typed** | xsync | tmap |
|---|---:|---:|---:|---:|
| Read Uniform (100k keys) | 1 | **12.5 ns · 79.9 M/s** | 15.2 ns · 65.6 M/s | 27.9 ns · 35.9 M/s |
| Read Uniform (100k keys) | 8 | **3.16 ns · 317 M/s** | 3.42 ns · 292 M/s | 6.63 ns · 151 M/s |
| Read Zipf (100k keys) | 1 | 10.2 ns · 98.5 M/s | **10.1 ns · 98.9 M/s** | 19.1 ns · 52.4 M/s |
| Read Zipf (100k keys) | 8 | 2.32 ns · 432 M/s | **2.20 ns · 455 M/s** | 4.05 ns · 247 M/s |
| Update Zipf (100k keys) | 1 | **15.4 ns · 65.1 M/s** | 58.7 ns · 17.0 M/s | 38.7 ns · 25.8 M/s |
| Update Zipf (100k keys) | 8 | **17.0 ns · 58.7 M/s** | 49.0 ns · 20.4 M/s | 33.3 ns · 30.1 M/s |
| Churn (insert + delete) | 1 | **107 ns · 9.32 M/s** | 126 ns · 7.94 M/s | 169 ns · 5.93 M/s |
| Churn (insert + delete) | 8 | 50.6 ns · 19.8 M/s | **48.1 ns · 20.8 M/s** | 69.6 ns · 14.4 M/s |
| InsertGrow 100k keys | 1 | 9.37 ms · 10.7 M keys/s | 14.2 ms · 7.04 M keys/s | **8.98 ms · 11.1 M keys/s** |
| InsertGrow 100k keys | 8 | **5.00 ms · 20.0 M keys/s** | 5.21 ms · 19.2 M keys/s | 6.19 ms · 16.2 M keys/s |
| InsertGrow 448k keys | 1 | 51.3 ms · 8.74 M keys/s | 77.3 ms · 5.79 M keys/s | **39.2 ms · 11.4 M keys/s** |
| InsertGrow 448k keys | 8 | 24.7 ms · 18.2 M keys/s | **21.6 ms · 20.7 M keys/s** | 25.0 ms · 17.9 M keys/s |
| Range 16 384 entries | 1 | **63.1 µs · 259 M entries/s** | 214 µs · 76.5 M entries/s | 131 µs · 125 M entries/s |
| Range 16 384 entries | 8 | **63.4 µs · 258 M entries/s** | 214 µs · 76.5 M entries/s | 132 µs · 124 M entries/s |

`Typed` is first in 8 of the 14 rows: both uniform-read rows, both update rows, the
single-CPU churn row, the 8-CPU 100k InsertGrow and both Range rows. Where it is behind:

- **Zipf reads** go to xsync: by 1% on one CPU (10.1 vs 10.2 ns) and 5% on 8 CPUs
  (2.20 vs 2.32 ns).
- **Churn on 8 CPUs** goes to xsync, 48.1 vs 50.6 ns.
- **InsertGrow on one CPU** goes to tmap: 8.98 vs 9.37 ms for 100k keys and 39.2 vs
  51.3 ms for 448k keys.
- **InsertGrow of 448k keys on 8 CPUs** goes to xsync, 21.6 vs 24.7 ms.

#### Memory footprint

Lower is leaner. **Bold = leanest.** String keys.

Retained heap, 500 000 live entries (B/entry):

| Value type | **Typed** | alosmap | tmap | xsync | sync.Map | cmap | map+RWMutex |
|---|---:|---:|---:|---:|---:|---:|---:|
| int64 values | **40.8** | 72.8 | 59.7 | 58.0 | 124.8 | 55.9 | 55.9 |
| \*Session ptr values | **104.8** | 128.8 | 126.4 | 122.0 | 180.7 | 119.8 | 119.9 |

Cache churn, held heap after 2 000 000 distinct insert+delete ops over a 10 000-entry working set (B/live):

| **Typed** | alosmap | tmap | xsync | sync.Map | cmap | map+RWMutex |
|---:|---:|---:|---:|---:|---:|---:|
| 73.6 | 99.3 | 126.7 | 94.5 | 177.5 | **61.2** | 73.4 |

`Typed` holds the least memory per live entry of all seven maps at 500 000 entries.
After heavy churn cmap is leanest (61.2 B), with `map + RWMutex` (73.4 B) and `Typed`
(73.6 B) level behind it; the `any` map holds 99.3 B, less than tmap and `sync.Map`.

---

### tmap's own benchmark suite

tmap ships its own benchmark module (`bench/`). These are **tmap's workloads and
tmap's harness**, run through tmap's own alosmap adapter (pointed at this repo's code)
against every map the harness knows: `TypedMap`, tmap, xsync, `sync.Map`, cmap, a
mutex-guarded `map` and a sharded map. `BenchmarkSuite` uses `int` keys and 524 288
distinct keys (large enough that reads are cache-miss-bound); the `-cold` rows start
from a presized but empty map, and Range scans 65 536 entries. The value types are
`int64`, `string`, two structs stored by value — `SessionSmall` (48 bytes, stored
inline by `TypedMap`) and `SessionBig` (152 bytes, more than the 64-byte inline limit,
so every `TypedMap` update allocates) — and pointers to those two structs. ns/op
unless marked µs or ms.

How often `TypedMap` is ahead, per value type (13 workloads each):

| Value type | 8 goroutines: fastest of all 7 | 1 goroutine: fastest of all 7 |
|---|---:|---:|
| `int64` | 8 | 10 |
| `*SessionSmall` | 9 | 9 |
| `*SessionBig` | 9 | 9 |
| `string` | 8 | 7 |
| `SessionSmall` | 7 | 6 |
| `SessionBig` | 6 | 3 |

Against tmap alone, `TypedMap` is faster in 71 of the 78 rows at 8 goroutines and 66
of 78 at 1 goroutine; against xsync alone it is faster in 51 of 78 at 8 goroutines and
56 of 78 at 1.

#### `int64` values, 8 goroutines

| tmap suite workload | **Typed** | tmap | xsync | sync.Map | cmap | map+Mutex | sharded map |
|---|---:|---:|---:|---:|---:|---:|---:|
| ReadUniform | 10.2 | 14.6 | **8.02** | 21.0 | 21.7 | 47.5 | 18.2 |
| ReadZipf | 3.52 | 5.45 | **3.51** | 11.6 | 14.8 | 40.2 | 13.3 |
| NegativeLookup | **3.26** | 3.74 | 6.25 | 26.1 | 18.9 | 47.6 | 14.4 |
| Update | **8.63** | 35.3 | 51.1 | 109 | 55.7 | 104 | 54.9 |
| Mixed90 | **4.58** | 7.12 | 7.95 | 17.9 | 65.0 | 71.6 | 50.9 |
| Mixed50 | **6.61** | 18.5 | 28.6 | 61.9 | 75.1 | 68.1 | 57.2 |
| Insert | **46.3** | 56.9 | 71.7 | 97.0 | 104 | 178 | 67.7 |
| LoadOrStore | 10.5 | 14.2 | **8.88** | 34.2 | 21.4 | 148 | 17.9 |
| Churn | 41.8 | 170 | **35.2** | 87.0 | 85.5 | 246 | 77.9 |
| Range (65 536 entries) | **245 µs** | 521 µs | 882 µs | 2.74 ms | 1.30 ms | 702 µs | 689 µs |
| Mixed90-cold | **4.58** | 7.14 | 8.24 | 14.1 | 51.6 | 71.5 | 51.0 |
| Mixed50-cold | **6.57** | 18.8 | 28.2 | 42.6 | 65.2 | 67.0 | 57.3 |
| LoadOrStore-cold | 10.9 | 14.4 | **9.54** | 32.8 | 41.8 | 154 | 57.4 |

#### `*SessionSmall` pointer values, 8 goroutines

| tmap suite workload | **Typed** | tmap | xsync | sync.Map | cmap | map+Mutex | sharded map |
|---|---:|---:|---:|---:|---:|---:|---:|
| ReadUniform | **6.96** | 14.6 | 8.03 | 21.6 | 23.0 | 48.1 | 18.2 |
| ReadZipf | 3.79 | 5.41 | **3.55** | 11.3 | 14.9 | 40.7 | 13.4 |
| NegativeLookup | 4.72 | **3.69** | 6.40 | 22.6 | 19.8 | 47.6 | 14.4 |
| Update | **9.38** | 35.2 | 57.1 | 122 | 55.2 | 102 | 55.1 |
| Mixed90 | **5.05** | 7.25 | 9.05 | 21.1 | 66.6 | 70.0 | 51.2 |
| Mixed50 | **7.25** | 18.7 | 32.1 | 64.0 | 77.7 | 66.3 | 57.3 |
| Insert | **54.6** | 73.0 | 106 | 94.0 | 126 | 189 | 75.0 |
| LoadOrStore | **7.08** | 14.1 | 8.71 | 25.7 | 22.7 | 149 | 18.0 |
| Churn | 54.4 | 181 | **37.3** | 86.5 | 85.8 | 242 | 78.9 |
| Range (65 536 entries) | **357 µs** | 531 µs | 879 µs | 3.59 ms | 1.46 ms | 705 µs | 691 µs |
| Mixed90-cold | **4.83** | 7.30 | 8.18 | 13.6 | 52.1 | 71.0 | 52.2 |
| Mixed50-cold | **6.98** | 19.1 | 29.3 | 42.3 | 65.2 | 66.7 | 57.4 |
| LoadOrStore-cold | 10.8 | 14.9 | **9.43** | 32.2 | 52.4 | 153 | 57.9 |

#### `int64` values, 1 goroutine

| tmap suite workload | **Typed** | tmap | xsync | sync.Map | cmap | map+Mutex | sharded map |
|---|---:|---:|---:|---:|---:|---:|---:|
| ReadUniform | 43.9 | 61.7 | **37.5** | 148 | 137 | 59.4 | 86.7 |
| ReadZipf | **19.6** | 29.7 | 21.0 | 71.5 | 61.1 | 28.5 | 35.0 |
| NegativeLookup | **15.7** | 17.4 | 29.8 | 151 | 123 | 44.1 | 58.2 |
| Update | **25.2** | 45.9 | 93.2 | 185 | 78.0 | 41.6 | 45.9 |
| Mixed90 | **22.4** | 33.8 | 30.0 | 86.5 | 64.0 | 33.0 | 36.6 |
| Mixed50 | **24.1** | 39.0 | 54.5 | 121 | 71.7 | 43.4 | 41.4 |
| Insert | 125 | **100.0** | 352 | 434 | 426 | 131 | 147 |
| LoadOrStore | 46.1 | 61.4 | **41.5** | 147 | 134 | 91.4 | 85.0 |
| Churn | **95.9** | 186 | 110 | 260 | 135 | 97.9 | 108 |
| Range (65 536 entries) | **243 µs** | 512 µs | 894 µs | 2.74 ms | 2.07 ms | 694 µs | 680 µs |
| Mixed90-cold | **21.9** | 28.6 | 25.5 | 52.5 | 42.7 | 30.0 | 36.4 |
| Mixed50-cold | **24.2** | 37.2 | 45.2 | 98.0 | 51.5 | 43.0 | 40.8 |
| LoadOrStore-cold | **57.9** | 62.0 | 74.7 | 342 | 335 | 88.5 | 101 |

#### `*SessionSmall` pointer values, 1 goroutine

| tmap suite workload | **Typed** | tmap | xsync | sync.Map | cmap | map+Mutex | sharded map |
|---|---:|---:|---:|---:|---:|---:|---:|
| ReadUniform | **33.9** | 77.1 | 40.6 | 131 | 143 | 75.6 | 117 |
| ReadZipf | 22.4 | 33.5 | **21.8** | 74.4 | 86.1 | 36.2 | 44.2 |
| NegativeLookup | 26.3 | **23.2** | 33.5 | 152 | 129 | 64.7 | 73.2 |
| Update | **29.0** | 66.0 | 68.7 | 156 | 110 | 54.7 | 65.4 |
| Mixed90 | **24.8** | 39.6 | 30.0 | 88.3 | 68.6 | 36.4 | 44.9 |
| Mixed50 | **39.0** | 52.9 | 48.3 | 217 | 74.0 | 47.5 | 52.0 |
| Insert | 212 | **142** | 387 | 448 | 544 | 172 | 186 |
| LoadOrStore | **34.0** | 74.0 | 41.8 | 153 | 152 | 114 | 107 |
| Churn | 144 | 212 | 118 | 262 | 136 | **97.7** | 107 |
| Range (65 536 entries) | **365 µs** | 531 µs | 866 µs | 3.57 ms | 2.77 ms | 826 µs | 778 µs |
| Mixed90-cold | **20.2** | 28.9 | 26.1 | 50.4 | 42.2 | 29.6 | 36.0 |
| Mixed50-cold | **23.3** | 38.1 | 48.0 | 94.5 | 52.0 | 36.7 | 40.8 |
| LoadOrStore-cold | **55.1** | 61.2 | 86.8 | 321 | 429 | 89.8 | 101 |

<details>
<summary><code>string</code> values, 8 and 1 goroutines</summary>

8 goroutines:

| tmap suite workload | **Typed** | tmap | xsync | sync.Map | cmap | map+Mutex | sharded map |
|---|---:|---:|---:|---:|---:|---:|---:|
| ReadUniform | 8.95 | 14.9 | **8.21** | 22.0 | 25.2 | 46.9 | 20.8 |
| ReadZipf | 5.02 | 6.38 | **3.70** | 12.2 | 15.1 | 45.8 | 14.0 |
| NegativeLookup | 4.78 | **3.65** | 6.31 | 22.8 | 19.4 | 45.6 | 14.6 |
| Update | **24.0** | 64.9 | 58.8 | 128 | 55.9 | 103 | 54.9 |
| Mixed90 | **6.14** | 11.5 | 9.83 | 26.2 | 67.9 | 72.5 | 52.7 |
| Mixed50 | **11.5** | 35.7 | 33.3 | 77.7 | 79.6 | 68.7 | 58.5 |
| Insert | **62.2** | 91.2 | 104 | 112 | 158 | 196 | 90.3 |
| LoadOrStore | **8.80** | 14.6 | 8.98 | 46.4 | 25.4 | 168 | 20.6 |
| Churn | 60.8 | 210 | **39.2** | 100 | 87.0 | 252 | 78.2 |
| Range (65 536 entries) | **492 µs** | 651 µs | 906 µs | 4.07 ms | 1.60 ms | 705 µs | 702 µs |
| Mixed90-cold | **5.77** | 10.6 | 8.60 | 15.1 | 53.3 | 72.4 | 52.7 |
| Mixed50-cold | **11.3** | 34.4 | 30.1 | 46.1 | 67.3 | 70.1 | 58.8 |
| LoadOrStore-cold | 14.5 | 15.8 | **10.2** | 55.1 | 64.1 | 165 | 64.5 |

1 goroutine:

| tmap suite workload | **Typed** | tmap | xsync | sync.Map | cmap | map+Mutex | sharded map |
|---|---:|---:|---:|---:|---:|---:|---:|
| ReadUniform | 42.7 | 74.1 | **40.8** | 133 | 184 | 71.2 | 104 |
| ReadZipf | 28.3 | 41.1 | **22.4** | 77.9 | 69.7 | 30.6 | 36.9 |
| NegativeLookup | 27.3 | **20.4** | 35.2 | 154 | 146 | 44.9 | 60.4 |
| Update | **38.7** | 93.3 | 72.7 | 493 | 82.6 | 60.4 | 47.2 |
| Mixed90 | **31.3** | 51.2 | 32.0 | 118 | 68.6 | 34.6 | 38.5 |
| Mixed50 | **35.3** | 73.4 | 51.9 | 266 | 74.7 | 38.8 | 43.6 |
| Insert | 223 | 199 | 443 | 507 | 560 | **193** | 205 |
| LoadOrStore | **47.4** | 74.5 | 53.0 | 213 | 162 | 107 | 103 |
| Churn | 166 | 266 | 124 | 307 | 142 | **102** | 111 |
| Range (65 536 entries) | **504 µs** | 644 µs | 898 µs | 3.96 ms | 2.97 ms | 793 µs | 718 µs |
| Mixed90-cold | **25.6** | 35.8 | 27.2 | 54.4 | 43.9 | 34.8 | 38.4 |
| Mixed50-cold | **30.6** | 57.3 | 50.2 | 125 | 55.4 | 38.2 | 43.2 |
| LoadOrStore-cold | 102 | **73.5** | 89.8 | 479 | 489 | 103 | 115 |

</details>

<details>
<summary><code>SessionSmall</code> values (48 bytes, by value), 8 and 1 goroutines</summary>

8 goroutines:

| tmap suite workload | **Typed** | tmap | xsync | sync.Map | cmap | map+Mutex | sharded map |
|---|---:|---:|---:|---:|---:|---:|---:|
| ReadUniform | 14.1 | 18.3 | **11.4** | 23.1 | 33.2 | 49.6 | 28.2 |
| ReadZipf | 8.41 | 10.2 | **6.06** | 13.5 | 18.6 | 43.2 | 15.8 |
| NegativeLookup | 7.39 | **6.12** | 8.50 | 23.7 | 24.9 | 48.0 | 18.8 |
| Update | **29.7** | 81.3 | 77.6 | 132 | 59.5 | 120 | 57.3 |
| Mixed90 | **9.39** | 16.5 | 13.1 | 28.2 | 82.3 | 104 | 68.2 |
| Mixed50 | **13.1** | 48.1 | 42.6 | 80.8 | 92.7 | 93.5 | 74.0 |
| Insert | **74.3** | 107 | 102 | 111 | 161 | 252 | 113 |
| LoadOrStore | 16.0 | 18.5 | **14.0** | 66.2 | 33.9 | 228 | 29.1 |
| Churn | 69.8 | 206 | **51.8** | 110 | 93.0 | 292 | 83.7 |
| Range (65 536 entries) | **727 µs** | 889 µs | 1.22 ms | 4.20 ms | 2.55 ms | 962 µs | 983 µs |
| Mixed90-cold | **8.96** | 14.9 | 10.9 | 17.0 | 67.7 | 99.0 | 66.2 |
| Mixed50-cold | **14.0** | 38.7 | 35.5 | 48.1 | 81.4 | 91.1 | 73.9 |
| LoadOrStore-cold | 24.4 | 22.9 | **17.2** | 73.6 | 108 | 212 | 88.0 |

1 goroutine:

| tmap suite workload | **Typed** | tmap | xsync | sync.Map | cmap | map+Mutex | sharded map |
|---|---:|---:|---:|---:|---:|---:|---:|
| ReadUniform | 92.0 | 137 | **58.5** | 142 | 219 | 138 | 153 |
| ReadZipf | 52.7 | 65.2 | **34.4** | 86.0 | 91.7 | 48.0 | 57.2 |
| NegativeLookup | 39.8 | **37.6** | 55.7 | 160 | 166 | 85.2 | 95.6 |
| Update | **48.8** | 144 | 168 | 514 | 94.5 | 55.5 | 61.5 |
| Mixed90 | 54.0 | 75.1 | **42.9** | 108 | 92.1 | 51.0 | 56.9 |
| Mixed50 | **52.9** | 117 | 110 | 262 | 93.8 | 53.4 | 61.5 |
| Insert | **245** | 282 | 540 | 475 | 676 | 246 | 257 |
| LoadOrStore | **97.0** | 151 | 109 | 381 | 225 | 161 | 159 |
| Churn | 193 | 301 | 181 | 344 | 153 | **114** | 126 |
| Range (65 536 entries) | **720 µs** | 914 µs | 1.19 ms | 4.23 ms | 3.91 ms | 984 µs | 974 µs |
| Mixed90-cold | 45.5 | 53.0 | **38.0** | 67.2 | 62.0 | 48.1 | 54.5 |
| Mixed50-cold | **46.6** | 83.3 | 71.9 | 156 | 76.5 | 52.1 | 57.2 |
| LoadOrStore-cold | 208 | 176 | 240 | 485 | 554 | **145** | 159 |

</details>

<details>
<summary><code>SessionBig</code> values (152 bytes, by value), 8 and 1 goroutines</summary>

8 goroutines:

| tmap suite workload | **Typed** | tmap | xsync | sync.Map | cmap | map+Mutex | sharded map |
|---|---:|---:|---:|---:|---:|---:|---:|
| ReadUniform | 17.7 | 25.5 | **15.4** | 30.6 | 45.7 | 47.4 | 26.9 |
| ReadZipf | 13.4 | 14.9 | **9.50** | 17.8 | 26.4 | 44.5 | 20.2 |
| NegativeLookup | 11.2 | **10.0** | 10.5 | 28.2 | 27.8 | 45.3 | 19.8 |
| Update | **47.1** | 125 | 124 | 160 | 60.4 | 132 | 58.6 |
| Mixed90 | **19.6** | 24.0 | 19.7 | 38.1 | 108 | 146 | 93.9 |
| Mixed50 | **33.6** | 80.7 | 69.0 | 104 | 114 | 122 | 92.5 |
| Insert | **118** | 127 | 149 | 134 | 244 | 280 | 136 |
| LoadOrStore | 21.8 | 25.2 | **19.9** | 112 | 46.4 | 224 | 27.9 |
| Churn | 99.6 | 222 | **68.2** | 139 | 110 | 295 | 110 |
| Range (65 536 entries) | **2.02 ms** | 3.35 ms | 3.46 ms | 7.17 ms | 6.15 ms | 3.47 ms | 3.66 ms |
| Mixed90-cold | 16.9 | 21.2 | **15.6** | 22.9 | 88.0 | 136 | 83.8 |
| Mixed50-cold | **28.5** | 55.6 | 44.0 | 60.4 | 102 | 124 | 92.6 |
| LoadOrStore-cold | 40.1 | 39.6 | **25.4** | 112 | 195 | 295 | 118 |

1 goroutine:

| tmap suite workload | **Typed** | tmap | xsync | sync.Map | cmap | map+Mutex | sharded map |
|---|---:|---:|---:|---:|---:|---:|---:|
| ReadUniform | 105 | 214 | **101** | 258 | 316 | 142 | 208 |
| ReadZipf | 79.6 | 104 | **54.0** | 173 | 153 | 119 | 106 |
| NegativeLookup | 73.3 | **55.1** | 75.8 | 222 | 173 | 101 | 149 |
| Update | 219 | 254 | 268 | 773 | 126 | **118** | 134 |
| Mixed90 | **92.0** | 164 | 114 | 214 | 131 | 129 | 141 |
| Mixed50 | 189 | 338 | 205 | 323 | **119** | 144 | 149 |
| Insert | **339** | 454 | 458 | 606 | 908 | 408 | 418 |
| LoadOrStore | 131 | 224 | **127** | 642 | 326 | 168 | 167 |
| Churn | 288 | 360 | 240 | 443 | 251 | **204** | 218 |
| Range (65 536 entries) | **2.00 ms** | 3.29 ms | 3.60 ms | 7.77 ms | 10.4 ms | 3.55 ms | 3.61 ms |
| Mixed90-cold | 74.5 | 83.5 | **57.8** | 89.1 | 88.5 | 70.9 | 78.9 |
| Mixed50-cold | 116 | 131 | 108 | 209 | 103 | **68.9** | 75.7 |
| LoadOrStore-cold | 379 | 306 | 329 | 698 | 1.12 µs | **238** | 366 |

</details>

<details>
<summary><code>*SessionBig</code> pointer values, 8 and 1 goroutines</summary>

8 goroutines:

| tmap suite workload | **Typed** | tmap | xsync | sync.Map | cmap | map+Mutex | sharded map |
|---|---:|---:|---:|---:|---:|---:|---:|
| ReadUniform | **6.84** | 15.9 | 8.05 | 26.1 | 22.4 | 47.9 | 18.3 |
| ReadZipf | 3.82 | 5.46 | **3.56** | 12.1 | 15.1 | 47.1 | 13.6 |
| NegativeLookup | 4.87 | **3.74** | 6.40 | 25.4 | 19.4 | 42.9 | 14.3 |
| Update | **9.49** | 35.3 | 59.0 | 102 | 55.8 | 102 | 55.1 |
| Mixed90 | **5.08** | 7.22 | 8.66 | 18.9 | 65.7 | 71.2 | 51.1 |
| Mixed50 | **7.28** | 19.1 | 33.0 | 51.8 | 78.5 | 67.0 | 57.6 |
| Insert | **50.1** | 72.4 | 103 | 87.5 | 130 | 181 | 76.2 |
| LoadOrStore | **7.10** | 14.2 | 8.83 | 29.1 | 22.3 | 152 | 18.2 |
| Churn | 54.0 | 181 | **37.5** | 87.3 | 86.0 | 242 | 77.0 |
| Range (65 536 entries) | **360 µs** | 527 µs | 880 µs | 3.94 ms | 1.36 ms | 709 µs | 696 µs |
| Mixed90-cold | **4.90** | 7.15 | 8.21 | 13.9 | 52.4 | 70.7 | 51.5 |
| Mixed50-cold | **7.26** | 19.1 | 29.9 | 42.4 | 65.3 | 66.7 | 58.0 |
| LoadOrStore-cold | 11.3 | 15.1 | **9.90** | 31.4 | 50.6 | 153 | 58.1 |

1 goroutine:

| tmap suite workload | **Typed** | tmap | xsync | sync.Map | cmap | map+Mutex | sharded map |
|---|---:|---:|---:|---:|---:|---:|---:|
| ReadUniform | **33.0** | 62.4 | 38.3 | 223 | 203 | 70.3 | 99.3 |
| ReadZipf | 22.4 | 41.6 | **21.6** | 104 | 62.5 | 42.4 | 50.4 |
| NegativeLookup | 27.6 | **17.5** | 30.3 | 232 | 124 | 44.2 | 65.3 |
| Update | **29.6** | 91.2 | 130 | 399 | 89.2 | 69.5 | 71.8 |
| Mixed90 | **24.9** | 49.4 | 30.4 | 139 | 65.9 | 30.8 | 43.7 |
| Mixed50 | **27.9** | 68.0 | 91.8 | 238 | 72.3 | 77.4 | 75.1 |
| Insert | 198 | **141** | 387 | 469 | 524 | 168 | 186 |
| LoadOrStore | **34.6** | 62.1 | 41.7 | 251 | 139 | 131 | 85.2 |
| Churn | 146 | 215 | 120 | 269 | 137 | **98.8** | 108 |
| Range (65 536 entries) | **359 µs** | 525 µs | 926 µs | 4.34 ms | 2.69 ms | 788 µs | 684 µs |
| Mixed90-cold | **21.1** | 29.4 | 25.9 | 51.3 | 43.2 | 29.9 | 36.1 |
| Mixed50-cold | **23.4** | 38.5 | 48.4 | 95.7 | 52.8 | 35.1 | 40.3 |
| LoadOrStore-cold | **56.0** | 61.8 | 85.6 | 406 | 457 | 91.4 | 102 |

</details>

Where `TypedMap` is behind in tmap's suite:

- At 8 goroutines `TypedMap` wins every Update, Mixed90, Mixed50, Insert and Range
  row. **Every Churn row at 8 goroutines goes to xsync** (for example 35.2 vs 41.8 ns
  with `int64` values), and so do **every LoadOrStore-cold row**, every ReadZipf row
  (with `int64` by 0.01 ns, 3.51 vs 3.52), Mixed90-cold with `SessionBig`, the
  ReadUniform rows for the four by-value types, and the LoadOrStore rows for `int64`,
  `SessionSmall` and `SessionBig`.
- **NegativeLookup goes to tmap** for every value type except `int64`, at both 8 and
  1 goroutines (3.69 vs 4.72 ns with `*SessionSmall` at 8 goroutines).
- **On one goroutine, values wider than a word lose about half their rows.** With
  `string`, `SessionSmall` and `SessionBig` values `TypedMap` wins 7, 6 and 3 of 13
  rows: xsync takes most reads, and the mutex-guarded map takes most churn rows.
  `SessionBig` Update goes to the mutex-guarded map (118 vs 219 ns for `TypedMap`,
  which allocates a new copy of the 152-byte value on every update).
- **Insert on one goroutine goes to tmap** with `int64` and pointer values (100 vs
  125 ns with `int64`), and to the mutex-guarded map with `string` values (193 vs
  223 ns).

#### Typed key/value combinations (`BenchmarkT_*`)

524 288 keys per map, Read and Update on a prefilled map, Insert into an empty one.
ns/op.

8 goroutines:

| Workload | **Typed** | tmap | xsync | sync.Map | cmap | map+Mutex | sharded map |
|---|---:|---:|---:|---:|---:|---:|---:|
| `string` → `int` Read | **9.08** | 18.3 | 10.5 | 22.0 | 26.9 | 47.0 | 23.4 |
| `string` → `int` Update | **22.0** | 42.9 | 66.0 | 141 | 65.6 | 208 | 68.0 |
| `string` → `int` Insert | 136 | 149 | 139 | **118** | 183 | 355 | 168 |
| `string` → `string` Read | 11.3 | 18.4 | **10.5** | 21.5 | 30.1 | 47.7 | 25.2 |
| `string` → `string` Update | **36.8** | 78.6 | 74.8 | 155 | 70.8 | 210 | 69.3 |
| `string` → `string` Insert | 142 | 176 | 151 | **117** | 186 | 370 | 194 |
| `int` → `int` Read | 9.70 | 13.8 | **7.42** | 19.8 | 21.6 | 48.0 | 17.7 |
| `int` → `int` Update | **18.2** | 40.2 | 56.1 | 132 | 61.6 | 182 | 61.4 |
| `int` → `int` Insert | **45.3** | 56.8 | 61.8 | 76.6 | 100.0 | 185 | 66.6 |
| `int` → pointer Read | **6.02** | 13.8 | 7.36 | 19.9 | 21.9 | 44.2 | 17.8 |
| `int` → pointer Update | **19.7** | 41.4 | 66.6 | 121 | 62.0 | 182 | 64.6 |
| `int` → pointer Insert | **45.0** | 71.9 | 77.6 | 91.7 | 139 | 193 | 90.7 |
| `int` → 48-byte struct Read | 14.8 | 18.3 | **11.2** | 23.2 | 33.2 | 46.1 | 27.8 |
| `int` → 48-byte struct Update | **47.0** | 73.7 | 78.1 | 145 | 64.8 | 194 | 76.4 |
| `int` → 48-byte struct Insert | **74.9** | 93.6 | 126 | 108 | 203 | 251 | 118 |

1 goroutine:

| Workload | **Typed** | tmap | xsync | sync.Map | cmap | map+Mutex | sharded map |
|---|---:|---:|---:|---:|---:|---:|---:|
| `string` → `int` Read | 50.6 | 110 | **49.5** | 136 | 178 | 86.1 | 121 |
| `string` → `int` Update | **113** | 136 | 170 | 439 | 165 | 126 | 134 |
| `string` → `int` Insert | **277** | 282 | 486 | 611 | 723 | 324 | 343 |
| `string` → `string` Read | 67.9 | 113 | **48.6** | 134 | 181 | 93.3 | 131 |
| `string` → `string` Update | 144 | 276 | 304 | 289 | 167 | **128** | 138 |
| `string` → `string` Insert | **321** | 397 | 539 | 613 | 826 | 450 | 467 |
| `int` → `int` Read | 41.2 | 59.6 | **36.4** | 137 | 134 | 59.7 | 82.8 |
| `int` → `int` Update | **88.3** | 112 | 129 | 270 | 137 | 103 | 111 |
| `int` → `int` Insert | 126 | **108** | 349 | 462 | 435 | 138 | 152 |
| `int` → pointer Read | **29.8** | 59.5 | 36.7 | 123 | 197 | 59.7 | 82.3 |
| `int` → pointer Update | **95.8** | 116 | 222 | 226 | 213 | 103 | 111 |
| `int` → pointer Insert | **184** | 214 | 284 | 468 | 585 | 219 | 228 |
| `int` → 48-byte struct Read | 83.0 | 97.9 | **53.1** | 143 | 269 | 139 | 152 |
| `int` → 48-byte struct Update | 166 | 250 | 176 | 279 | 248 | **114** | 120 |
| `int` → 48-byte struct Insert | **319** | 344 | 471 | 433 | 644 | 396 | 385 |

At 8 goroutines `TypedMap` is fastest in 10 of 15 rows, including every Update row.
`sync.Map` takes both string-key Insert rows and xsync takes three Read rows. At 1
goroutine it is fastest in 8 of 15; the mutex map takes the `string` and 48-byte-struct
Update rows, xsync takes four Read rows and tmap the `int` → `int` Insert row. The 48-byte struct
holds an `int64`, a `string` and an `[]int`.

#### Store to one hot key (`BenchmarkStoreHot`)

Every goroutine overwrites the same key. ns/op.

8 goroutines:

| Value type | **Typed** | tmap | xsync | sync.Map | cmap | map+Mutex | sharded map |
|---|---:|---:|---:|---:|---:|---:|---:|
| `int64` | **24.9** | 79.7 | 89.8 | 112 | 92.9 | 72.7 | 79.6 |
| `string` | 103 | 95.3 | 90.4 | 147 | 100 | **77.6** | 82.1 |
| `SessionBig` (by value) | **91.1** | 138 | 124 | 193 | 123 | 94.8 | 99.1 |

1 goroutine:

| Value type | **Typed** | tmap | xsync | sync.Map | cmap | map+Mutex | sharded map |
|---|---:|---:|---:|---:|---:|---:|---:|
| `int64` | **13.8** | 30.9 | 48.4 | 75.1 | 42.6 | 30.4 | 33.5 |
| `string` | **22.3** | 64.9 | 56.8 | 103 | 43.7 | 31.1 | 34.0 |
| `SessionBig` (by value) | 94.1 | 112 | 96.5 | 155 | 55.7 | **41.9** | 44.4 |

With `string` values at 8 goroutines the mutex map is fastest (77.6 ns vs 103 ns for
`TypedMap`, which is sixth of seven here, ahead of `sync.Map` only). A `string` is two
words, so `TypedMap` cannot write it with one atomic store and goes through the entry's
inline value buffer instead. With `SessionBig` `TypedMap` is fastest at 8 goroutines
(91.1 vs 94.8 ns for the mutex map), while on 1 goroutine the mutex map is 2.2× faster
(41.9 vs 94.1 ns); `TypedMap` allocates a copy per update for values over 64 bytes.

#### Atomic read-modify-write (`BenchmarkComputeInc*`, `BenchmarkRateLimit*`)

Only maps with a native read-modify-write are included: `Compute` for `TypedMap`,
tmap and xsync, and one locked read-modify-write for the mutex and sharded maps.
`sync.Map` and cmap have no such primitive. `ComputeInc` increments pre-seeded
counters; `RateLimit` creates each counter on first touch. ns/op, median of 5 runs.
This table and the token-bucket table below were re-measured, with every map re-run in
the same session, after `Compute` moved its callback under the shard lock.

8 goroutines:

| Workload | **Typed** | tmap | xsync | map+Mutex | sharded map |
|---|---:|---:|---:|---:|---:|
| ComputeInc Zipf | **36.4** | 41.7 | 53.1 | 115 | 62.8 |
| ComputeInc Uniform | 28.8 | 31.6 | **22.8** | 161 | 39.2 |
| RateLimit Zipf | **37.6** | 42.0 | 51.5 | 112 | 64.5 |
| RateLimit Uniform | 29.2 | 31.2 | **22.6** | 162 | 39.6 |

1 goroutine:

| Workload | **Typed** | tmap | xsync | map+Mutex | sharded map |
|---|---:|---:|---:|---:|---:|
| ComputeInc Zipf | 66.5 | 53.1 | 86.2 | **52.3** | 55.9 |
| ComputeInc Uniform | 128 | 118 | 120 | **97.5** | 107 |
| RateLimit Zipf | 66.8 | **52.3** | 65.3 | 52.5 | 55.9 |
| RateLimit Uniform | 111 | **94.0** | 103 | 94.9 | 105 |

At 8 goroutines `TypedMap` is fastest in both Zipf rows and second to xsync in both
Uniform rows (28.8 vs 22.8 ns). At 1 goroutine it is slowest in three of the four rows
and fourth of five in ComputeInc Zipf; the mutex map is fastest in both ComputeInc rows
(52.3 vs 66.5 ns and 97.5 vs 128 ns). `Compute` holds the shard lock while `fn` runs,
so `Compute` calls on one key never overlap; before that change it tried a lock-free
compare-and-swap first and was fastest in all eight rows, but `fn` could run several
times and concurrently on the same key.

#### Token-bucket rate limiter with and without TTL (`BenchmarkRateLimitTTL*`)

tmap's model of a per-IP token bucket: a 24-byte value updated in place on every hit.
tmap, the mutex map and the sharded map run it with and without a one-hour TTL.
**`TypedMap` runs it without a TTL**: the harness's alosmap adapter calls plain
`Compute`, which makes a key permanent (it does not use `ComputeKeepTTL`), so compare
its column with the "no TTL" columns. ns/op.

8 goroutines:

| Workload | tmap + TTL | map+Mutex + TTL | sharded + TTL | **Typed** (no TTL) | tmap (no TTL) | map+Mutex (no TTL) | sharded (no TTL) |
|---|---:|---:|---:|---:|---:|---:|---:|
| RateLimitTTL Zipf | 85.1 | 143 | 76.6 | **54.4** | 82.6 | 128 | 69.1 |
| RateLimitTTL Uniform | 58.2 | 228 | 51.5 | **32.5** | 54.1 | 192 | 45.9 |

1 goroutine:

| Workload | tmap + TTL | map+Mutex + TTL | sharded + TTL | **Typed** (no TTL) | tmap (no TTL) | map+Mutex (no TTL) | sharded (no TTL) |
|---|---:|---:|---:|---:|---:|---:|---:|
| RateLimitTTL Zipf | 113 | 77.1 | 84.7 | 99.1 | 103 | **63.7** | 67.4 |
| RateLimitTTL Uniform | 227 | 178 | 181 | 130 | 204 | **128** | 133 |

At 8 goroutines `TypedMap` is fastest in both rows. At 1 goroutine the mutex map without
a TTL is fastest in both (63.7 vs 99.1 ns for `TypedMap` with Zipf keys, 128 vs 130 ns
with uniform keys).

### TTL entries vs tmap

Same machine and run as the tmap suite tables above, except the two read-modify-write
tables, which were re-measured later.

tmap's own TTL benchmark (`BenchmarkTTL`, through tmap's alosmap adapter): `int` keys
and `int64` values with a one-hour TTL, so nothing expires during the run. Updates go
through `StoreWithTTL` for `TypedMap` and `Store` on a `WithTTL` map for tmap. All
three maps are also shown without a TTL. ns/op.

8 goroutines:

| Workload | **Typed** + TTL | tmap + TTL | sharded + TTL | **Typed** (no TTL) | tmap (no TTL) | sharded (no TTL) |
|---|---:|---:|---:|---:|---:|---:|
| Update | 24.3 | 51.4 | 57.0 | **8.58** | 34.5 | 59.3 |
| ReadUniform | **7.93** | 20.6 | 25.4 | 10.3 | 14.5 | 18.6 |
| ReadZipf | 4.28 | 7.03 | 14.2 | **3.49** | 5.40 | 13.3 |
| Mixed90 | 6.29 | 10.2 | 60.3 | **4.48** | 7.11 | 50.7 |
| Mixed50 | 13.5 | 26.3 | 67.8 | **6.56** | 18.6 | 57.4 |

1 goroutine:

| Workload | **Typed** + TTL | tmap + TTL | sharded + TTL | **Typed** (no TTL) | tmap (no TTL) | sharded (no TTL) |
|---|---:|---:|---:|---:|---:|---:|
| Update | 67.3 | 63.5 | 57.9 | **24.7** | 45.9 | 45.4 |
| ReadUniform | **40.3** | 83.1 | 135 | 43.8 | 62.7 | 88.6 |
| ReadZipf | 27.0 | 38.5 | 44.6 | **19.7** | 30.0 | 35.1 |
| Mixed90 | 31.9 | 43.3 | 47.0 | **22.3** | 33.6 | 36.7 |
| Mixed50 | 49.8 | 53.1 | 52.3 | **23.9** | 39.1 | 40.9 |

With a TTL, `TypedMap` is ahead of tmap in all 5 rows at 8 goroutines and 4 of 5 at
1 goroutine; there tmap takes Update (63.5 vs 67.3 ns), and the sharded map is ahead of
both (57.9 ns). A TTL costs `TypedMap` more on writes than it costs tmap — Update goes
from 8.58 to 24.3 ns at 8 goroutines, where tmap goes from 34.5 to 51.4 ns — because
every TTL write takes the shard lock and reads the exact clock (see
[TTL entries](#ttl-entries)).

A wider comparison harness (not part of this repo) drives both maps with
`StoreWithTTL` and a one-hour TTL, using `int` keys with `int64` values and `string`
keys with pointer values. The 64k and 1M rows pick random keys from a prefilled set
and run on every thread. Fill inserts 100 000 keys into a presized or a growing map,
from one goroutine or from all of them. Len, Range and SweepIdle (a cleanup pass with
nothing due) run on 100 000 live entries. SweepExpired removes 100 000 entries whose
2 ms TTL has passed. "8 thr" and "1 thr" are the `GOMAXPROCS` setting.

| Workload | unit | **Typed** 8 thr | tmap 8 thr | **Typed** 1 thr | tmap 1 thr |
|---|---|---:|---:|---:|---:|
| Update int → int64 64k keys | ns/op | **14.6** | 18.4 | 80.2 | **73.5** |
| Update int → int64 1M keys | ns/op | **37.4** | 40.4 | 269 | **227** |
| Update string → ptr 64k keys | ns/op | **19.0** | 26.7 | **116** | 155 |
| Update string → ptr 1M keys | ns/op | **51.1** | 59.9 | **373** | 376 |
| Read int → int64 64k keys | ns/op | **6.21** | 9.25 | **29.6** | 40.4 |
| Read int → int64 1M keys | ns/op | **22.6** | 32.3 | **131** | 152 |
| Read string → ptr 64k keys | ns/op | **11.2** | 17.8 | **55.4** | 105 |
| Read string → ptr 1M keys | ns/op | **44.1** | 48.1 | **206** | 285 |
| ReadMiss int → int64 64k keys | ns/op | **3.99** | 5.13 | **18.4** | 26.2 |
| ReadMiss int → int64 1M keys | ns/op | **11.3** | 13.2 | **67.2** | 77.7 |
| ReadMiss string → ptr 64k keys | ns/op | **6.48** | 8.37 | **32.4** | 41.7 |
| ReadMiss string → ptr 1M keys | ns/op | **24.5** | 27.0 | **137** | 213 |
| Mixed90 int → int64 64k keys | ns/op | **7.56** | 10.5 | **35.7** | 45.6 |
| Mixed90 int → int64 1M keys | ns/op | **24.8** | 27.7 | **151** | 174 |
| Mixed90 string → ptr 64k keys | ns/op | **13.0** | 19.2 | **65.6** | 116 |
| Mixed90 string → ptr 1M keys | ns/op | 45.1 | **42.6** | **239** | 298 |
| LoadOrStoreHit int → int64 64k keys | ns/op | **8.88** | 9.28 | 41.9 | **40.6** |
| LoadOrStoreHit int → int64 1M keys | ns/op | 32.7 | **31.6** | 174 | **155** |
| LoadOrStoreHit string → ptr 64k keys | ns/op | **14.0** | 18.0 | **76.1** | 106 |
| LoadOrStoreHit string → ptr 1M keys | ns/op | **46.9** | 49.0 | **274** | 286 |
| Churn int → int64 64k keys | ns/op | 38.9 | **27.6** | 153 | **124** |
| Churn int → int64 1M keys | ns/op | 64.0 | **54.6** | 348 | **320** |
| Churn string → ptr 64k keys | ns/op | 45.4 | **37.9** | **208** | 217 |
| Churn string → ptr 1M keys | ns/op | 82.8 | **72.0** | 465 | **437** |
| Fill int → int64 presized 1worker | ns/key | 111 | **66.6** | 121 | **64.2** |
| Fill int → int64 growing 1worker | ns/key | 128 | **116** | 142 | **111** |
| Fill int → int64 presized allcpus | ns/key | 42.2 | **19.4** | 121 | **63.8** |
| Fill int → int64 growing allcpus | ns/key | **49.7** | 74.8 | 142 | **110** |
| Fill string → ptr presized 1worker | ns/key | 126 | **85.4** | 144 | **105** |
| Fill string → ptr growing 1worker | ns/key | **153** | 193 | **182** | 271 |
| Fill string → ptr presized allcpus | ns/key | 45.0 | **25.9** | 144 | **106** |
| Fill string → ptr growing allcpus | ns/key | **59.8** | 125 | **184** | 269 |
| Len int → int64 | ns/op | **386** | 1.28 µs | **377** | 1.17 µs |
| Len string → ptr | ns/op | **17.1** | 1.22 µs | **16.8** | 1.18 µs |
| Range int → int64 | ns/key | **7.47** | 18.3 | **7.18** | 17.8 |
| Range string → ptr | ns/key | **7.22** | 18.3 | **7.11** | 18.1 |
| SweepIdle int → int64 | ns/op | **1.38 µs** | 12.9 µs | **1.36 µs** | 12.7 µs |
| SweepIdle string → ptr | ns/op | **1.37 µs** | 12.9 µs | **1.36 µs** | 12.8 µs |
| SweepExpired int → int64 | ns/key | **22.2** | 24.1 | **22.1** | 26.9 |
| SweepExpired string → ptr | ns/key | **21.9** | 27.1 | **23.1** | 74.4 |

`TypedMap` is faster than tmap in 29 of the 40 rows at 8 threads and 27 of 40 at
1 thread, including every Update row at 8 threads. Where it is behind:

- **Update** (`StoreWithTTL` on a live key) is 1.09–1.19× slower with `int` keys at
  1 thread. Every TTL write takes the shard lock and reads the runtime's exact clock,
  so that an entry can never expire early.
- **Churn** (`Delete` then `StoreWithTTL` of the same key) is 1.15–1.41× slower at
  8 threads and 1.06–1.23× slower in three of four rows at 1 thread. Both the delete
  and the re-insert take the shard lock.
- **Fill into a presized map** is 1.5–2.2× slower at 8 threads and 1.4–1.9× slower at
  1 thread, and Fill of a growing map with `int` keys from one goroutine is 1.1–1.3×
  slower. Filling a growing map from all threads, `TypedMap` is ahead except for `int`
  keys at 1 thread.
- **LoadOrStoreHit with `int` keys** at 1M keys (both thread counts) and 64k keys
  (1 thread), and **Mixed90 with 1M `string` keys at 8 threads**, by 3–12%.

Memory and expiry, same harness and machine. Memory is the heap growth for 500 000
TTL entries; expiry is how long after a 150 ms TTL a `Load` stops returning the key
(min / median / max of 9 trials):

| Measure | **Typed** | tmap |
|---|---:|---:|
| Bytes/entry, `int` → `int64`, presized | **40.8** | 55.5 |
| Bytes/entry, `int` → `int64`, grown | **40.8** | 54.6 |
| Bytes/entry, `string` → pointer, presized | **48.8** | 79.1 |
| Bytes/entry, `string` → pointer, grown | **48.8** | 71.4 |
| Expiry delay | **0.01 / 0.99 / 1.00 ms** | 15.05 / 15.09 / 15.11 ms |

tmap removes expired entries in a periodic sweep; with its sweep interval set to 1 ms
the delay was 1.94 / 2.01 / 2.21 ms. `TypedMap` stamps each deadline from the
runtime's exact clock and checks it against turbo's cached clock, which is refreshed
about every millisecond and never runs ahead, so an entry never disappears early and,
on a machine with spare CPU, disappears about 1 ms late.

### Memory in tmap's suite

tmap's `TestMapMemoryFootprint`: retained heap per entry with 1 048 576 `int` keys,
B/entry. "plain map" is a `map` with no locking, for reference.

| Value type (1 048 576 entries) | **Typed** | tmap | xsync | sync.Map | cmap | map+Mutex | sharded map | plain map (no locking) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| int64 (by value; tmap: inline) (raw ≈ 16 B) | 36.5 | 36.0 | 48.5 | 122.0 | **35.4** | 36.1 | 36.1 | 36.1 |
| string (by value; tmap: boxed) (raw ≈ 24 B) | **64.0** | 68.0 | 72.5 | 154.0 | 68.7 | 69.3 | 69.3 | 69.3 |
| SessionSmall (by value; tmap: boxed) (raw ≈ 56 B) | **80.0** | 84.0 | 96.5 | 162.2 | 114.9 | 128.1 | 128.1 | 128.1 |
| SessionBig (by value; tmap: boxed) (raw ≈ 168 B) | 216.0 | 212.0 | **208.5** | 298.1 | 211.4 | 212.1 | 212.1 | 212.1 |
| *SessionSmall (by pointer; tmap: direct pointer) (raw ≈ 64 B) | **80.0** | 84.0 | 96.5 | 162.0 | 83.4 | 84.1 | 84.1 | 84.1 |
| *SessionBig (by pointer; tmap: direct pointer) (raw ≈ 176 B) | **208.0** | 212.0 | 224.5 | 298.0 | 211.4 | 212.1 | 212.1 | 212.1 |

`TypedMap` is leanest with `string`, `SessionSmall`, `*SessionSmall` and `*SessionBig`
values. cmap is leanest with `int64` values (35.4 vs 36.5 B), and with `SessionBig`
stored by value xsync is leanest (208.5 B) and `TypedMap` is last but `sync.Map`
(216.0 B); `TypedMap` keeps values over 64 bytes in a separate heap copy.

### tmap's conformance tests

tmap's `bench/conformance_test.go` is a correctness battery that runs every map in its
harness through the same checks. `TypedMap` is wired into 8 of its 10 tests and
**passes all 8**, also under `-race`. The other two (`TestConfLostUpdateStoreVsCompute`
and `TestConfNoLostIncrement`) have no alosmap adapter in tmap's harness.

| tmap conformance test | What it checks | `TypedMap` |
|---|---|---|
| `TestConfDifferential` (`int/int`, `string/int`, `int/string`, `string/string`, `string/big`, `int32/int`) | results compared against a plain `map[K]V` | pass |
| `TestConfProvenanceIntKey` | concurrent readers never see one key's value tagged for another key | pass |
| `TestConfProvenanceStringKey` | the same, with string keys | pass |
| `TestConfLoadAndDeleteVsStore` | `LoadAndDelete` racing a `Store` yields only linearizable outcomes | pass |
| `TestConfGCRetention` (pointer, boxed, struct-with-pointer values) | values held only by the map survive garbage collection | pass |
| `TestConfNoDroppedWriteUnderGrow` | no insert is lost while goroutines force repeated table growth | pass |
| `TestConfNoDroppedUpdateUnderGrow` | no update to an existing key is lost while the table migrates | pass |
| `TestConfChurnGrow` | concurrent Store + Delete churn with table growth, contents verified afterwards | pass |

tmap's `TestCapabilityMatrix` failed in this run, for a reason unrelated to any map:
its golden file had Windows line endings after being copied to the Linux machine, and
the test compares bytes. The matrix it renders is also out of date for alosmap (it
lists `Len`, `Compute` and `Swap` as missing); the
[support matrix](#what-alosmap-supports--and-what-it-doesnt) above is checked against
the current source instead.

---

### Why it's fast

The core design rests on four ideas:

1. **Type-stable writes without allocation.** Each `Map` entry keeps the value's
   dynamic type word, fixed for the entry's life, beside an atomic data word. Storing a
   value of the same type swaps the data word with one compare-and-swap, so readers
   always see a matching `(type, data)` pair and the map allocates nothing. A new entry
   is created only for a type change, a hit-limited write, or a write through a value
   cloner. A `TypedMap` keeps small values in one atomic word and values up to 64 bytes
   inline in the entry.

2. **One call per lookup.** Each operation hashes the key and checks the first group
   inside one internal function, so a hit costs a single call with no interface boxing
   on the read path.

3. **Batched, deferred inserts.** New entries come from per-shard batches (8 per
   allocation by default), and nothing is allocated until the probe confirms the key is
   absent. The `any` map copies string keys of 1–16 bytes into the entry itself.

4. **Batched, prefetched Range.** Range reads one control word per 7-slot group, 16
   groups at a time, and on tables of 512 or more groups it prefetches the table 32 groups
   ahead of the scan (on amd64).

### Direct pointer mutation (the recommended pattern for hot state)

Once a pointer is in the map, you don't have to write through the map again
to mutate the pointed-to value — `Load` the pointer once and use atomics on
the struct directly:

Single goroutine (`BenchmarkAlos_LoadedPointer`):

| Mutation through a loaded pointer | ns/op | ops/sec | allocs/op |
|---|---:|---:|---:|
| `atomic.Int64.Add` | 4.53 | 221 M/s | 0 |
| `atomic.Bool.Store` | 6.24 | 160 M/s | 0 |
| `atomic.Value.Store` | 8.00 | 125 M/s | 0 |
| `StringSet` | 59.1 | 16.9 M/s | 2 |

### Value and key semantics

- **Values are stored by reference.** `m.Store(k, ptr)` keeps `ptr`; if you
  mutate the pointed-to struct after Store, the mutation is visible on the
  next `Load`. This is the basis of the direct-pointer mutation pattern. A `Map`
  built with a value cloner stores the clone instead.
- **The `any` map copies string keys** at insertion (into the entry itself for keys
  of 1–16 bytes, via `strings.Clone` for longer ones), so callers cannot corrupt
  lookup invariants by mutating the underlying bytes (via `unsafe`) after Store. The
  copy is made on every insert, including re-inserting a deleted key, and never when
  updating an existing key. `TypedMap[string, V]` keeps the caller's string as given.

## Examples

These examples are intentionally larger than a minimal snippet. Each one combines
multiple APIs so you can see how the pieces fit together in real code.

Imports are omitted for brevity. Add `fmt`, `strings`, `sync`, `sync/atomic`, and
`time` as needed. Most examples are function bodies; examples 24 and 25 show the
package-level type they need above `main`. `Range` and `Snapshot` visit entries in no
particular order, so examples that print from them can print lines in a different
order on each run.

### 1. Basic string-key lifecycle with `Store`, `Get`, `Has`, `Delete`, and `Len`

```go
m := alosmap.New()
defer m.Close()

m.Store(alosmap.S("cfg:theme"), "solarized")
m.Store(alosmap.S("cfg:locale"), "en-AU")

theme, _ := m.Get(alosmap.S("cfg:theme"))
fmt.Println(theme) // solarized
fmt.Println(m.Has(alosmap.S("cfg:locale"))) // true
fmt.Println(m.Len()) // 2

m.Store(alosmap.S("cfg:theme"), "tokyo-night")
updated, _ := m.Load(alosmap.S("cfg:theme"))
fmt.Println(updated) // tokyo-night

old, deleted := m.Delete(alosmap.S("cfg:locale"))
fmt.Println(old, deleted) // en-AU true
fmt.Println(m.Has(alosmap.S("cfg:locale"))) // false
fmt.Println(m.Len()) // 1
```

### 2. Direct pointer mutation with atomic add, subtract, `StringSet`, and `Range`

```go
type Session struct {
	Hits   atomic.Int64
	Bytes  atomic.Int64
	Name   atomic.Value
	Status atomic.Value
	Active atomic.Bool
}

m := alosmap.New()
defer m.Close()

sess := &Session{}
sess.Name.Store("alice")
sess.Status.Store("warm")
sess.Active.Store(true)
m.Store(alosmap.S("sess:1"), sess)

ptr, _ := m.Load(alosmap.S("sess:1"))
live := ptr.(*Session)
live.Hits.Add(1)
live.Bytes.Add(512)
live.Bytes.Add(-128)
alosmap.StringSet(&live.Name, "alice-prod")
alosmap.StringSet(&live.Status, "ready")
live.Active.Store(false)

ptr2, _ := m.Load(alosmap.S("sess:1"))
same := ptr2.(*Session)
fmt.Println(live == same) // true

m.Range(func(key alosmap.Key, value any) bool {
	v := value.(*Session)
	fmt.Println(key.String(), v.Hits.Load(), v.Bytes.Load(), v.Name.Load(), v.Status.Load(), v.Active.Load())
	return true
})
```

### 3. Int64-key account ledger with transfer, subtraction, and `Snapshot`

```go
type Account struct {
	Balance atomic.Int64
	Label   atomic.Value
}

m := alosmap.New(alosmap.WithCapacity(100_000))
defer m.Close()

for _, id := range []int64{1001, 1002, 1003} {
	acc := &Account{}
	acc.Balance.Store(1_000)
	acc.Label.Store(fmt.Sprintf("acct-%d", id))
	m.Store(alosmap.I(id), acc)
}

fromValue, _ := m.Load(alosmap.I(1001))
toValue, _ := m.Load(alosmap.I(1002))
from := fromValue.(*Account)
to := toValue.(*Account)

from.Balance.Add(-250)
to.Balance.Add(250)
alosmap.StringSet(&from.Label, "acct-1001-debited")

pairs := m.Snapshot()
for _, pair := range pairs {
	acc := pair.Value.(*Account)
	fmt.Println(pair.Key.Int64Val(), acc.Balance.Load(), acc.Label.Load())
}
```

### 4. TTL cache entry with manual cleanup, `Peek`, `Has`, and `Stats`

```go
m := alosmap.New(alosmap.WithoutCleanup())
defer m.Close()

m.StoreWithTTL(alosmap.S("page:/home"), "<html>cached</html>", 20*time.Millisecond)

cached, ok := m.Peek(alosmap.S("page:/home"))
fmt.Println(cached, ok) // <html>cached</html> true
fmt.Println(m.Has(alosmap.S("page:/home"))) // true

time.Sleep(30 * time.Millisecond)

_, ok = m.Load(alosmap.S("page:/home"))
fmt.Println(ok) // false

m.CleanupNow()
stats := m.Stats()
fmt.Println(stats.ExpiredDeletes >= 1) // true
fmt.Println(stats.LiveEntries)          // 0
```

### 5. Hit-limited OTP flow with `Peek`, `Load`, `Has`, and `Range`

```go
m := alosmap.New()
defer m.Close()

m.StoreWithHits(alosmap.S("otp:12345"), "secret-code", 2)

peeked, _ := m.Peek(alosmap.S("otp:12345"))
fmt.Println(peeked) // secret-code

first, _ := m.Load(alosmap.S("otp:12345"))
second, _ := m.Load(alosmap.S("otp:12345"))
_, ok := m.Load(alosmap.S("otp:12345"))

liveCount := 0
m.Range(func(key alosmap.Key, value any) bool {
	liveCount++
	return true
})

fmt.Println(first, second, ok) // secret-code secret-code false
fmt.Println(m.Has(alosmap.S("otp:12345"))) // false
fmt.Println(liveCount) // 0
```

### 6. TTL and hits together, including the `SetWithTTLAndHits` alias

```go
m := alosmap.New()
defer m.Close()

m.SetWithTTLAndHits(alosmap.S("promo:summer"), "20%-off", 30*time.Second, 2)

first, _ := m.Load(alosmap.S("promo:summer"))
second, _ := m.Load(alosmap.S("promo:summer"))
_, ok := m.Load(alosmap.S("promo:summer"))
fmt.Println(first, second, ok) // 20%-off 20%-off false

m.StoreWithTTLAndHits(alosmap.S("promo:summer"), "25%-off", time.Minute, 3)
current, _ := m.Peek(alosmap.S("promo:summer"))
fmt.Println(current) // 25%-off
```

### 7. `LoadOrStore` for once-only config initialization with `Len` and `Stats`

```go
m := alosmap.New()
defer m.Close()

dsn, loaded := m.LoadOrStore(alosmap.S("config:db"), "postgres://localhost/app")
timeout, timeoutLoaded := m.LoadOrStore(alosmap.S("config:timeout"), 5*time.Second)
dsn2, loaded2 := m.LoadOrStore(alosmap.S("config:db"), "mysql://shadow-db")

fmt.Println(dsn, loaded) // postgres://localhost/app false
fmt.Println(timeout, timeoutLoaded) // 5s false
fmt.Println(dsn2, loaded2) // postgres://localhost/app true

stats := m.Stats()
fmt.Println(m.Len()) // 2
fmt.Println(stats.LiveEntries) // 2
```

### 8. `LoadOrStoreWithOptions` for a TTL-bound pointer singleton

```go
type SessionBucket struct {
	Requests atomic.Int64
	Region   atomic.Value
}

m := alosmap.New()
defer m.Close()

opts := alosmap.EntryOptions{TTL: 5 * time.Minute, Hits: 1000}
actual, loaded := m.LoadOrStoreWithOptions(alosmap.S("bucket:eu-west"), &SessionBucket{}, opts)
bucket := actual.(*SessionBucket)
bucket.Requests.Add(1)
bucket.Region.Store("eu-west-1")

again, loaded2 := m.LoadOrStoreWithOptions(alosmap.S("bucket:eu-west"), &SessionBucket{}, opts)
same := again.(*SessionBucket)

fmt.Println(loaded, loaded2) // false true
fmt.Println(bucket == same) // true
fmt.Println(m.Has(alosmap.S("bucket:eu-west"))) // true
```

### 9. `Swap` and `SwapWithOptions` for leader handoff and cache refresh

```go
m := alosmap.New()
defer m.Close()

m.Store(alosmap.S("leader"), "node-a")
m.Store(alosmap.S("cache:/feed"), "v1")

oldLeader, leaderOK := m.Swap(alosmap.S("leader"), "node-b")
oldPage, pageOK := m.SwapWithOptions(
	alosmap.S("cache:/feed"),
	"v2",
	alosmap.EntryOptions{TTL: time.Hour},
)

leader, _ := m.Get(alosmap.S("leader"))
page, _ := m.Load(alosmap.S("cache:/feed"))

fmt.Println(oldLeader, leaderOK, leader) // node-a true node-b
fmt.Println(oldPage, pageOK, page) // v1 true v2
```

### 10. `CompareAndSwap` and `CompareAndSwapWithOptions` for guarded upgrades

```go
m := alosmap.New()
defer m.Close()

m.Store(alosmap.S("schema"), "v1")
m.StoreWithTTL(alosmap.S("lock"), "holder-a", time.Minute)

schemaMoved := m.CompareAndSwap(alosmap.S("schema"), "v1", "v2")
schemaFailed := m.CompareAndSwap(alosmap.S("schema"), "v1", "v3")
leaseMoved := m.CompareAndSwapWithOptions(
	alosmap.S("lock"),
	"holder-a",
	"holder-b",
	alosmap.EntryOptions{TTL: 2 * time.Minute},
)

schema, _ := m.Load(alosmap.S("schema"))
lease, _ := m.Load(alosmap.S("lock"))

fmt.Println(schemaMoved, schemaFailed, leaseMoved) // true false true
fmt.Println(schema, lease) // v2 holder-b
```

### 11. `CompareAndDelete` for pending-work cleanup plus normal `Delete`

```go
m := alosmap.New()
defer m.Close()

m.Store(alosmap.S("job:99"), "pending")

fmt.Println(m.CompareAndDelete(alosmap.S("job:99"), "running")) // false
fmt.Println(m.CompareAndDelete(alosmap.S("job:99"), "pending")) // true
fmt.Println(m.Has(alosmap.S("job:99"))) // false

m.Store(alosmap.S("job:99"), "done")
old, deleted := m.Delete(alosmap.S("job:99"))
fmt.Println(old, deleted) // done true
```

### 12. `StoreWithOptions` with reusable `EntryOptions` and the `Get` alias

```go
m := alosmap.New()
defer m.Close()

opts := alosmap.EntryOptions{TTL: 30 * time.Second, Hits: 4}
m.StoreWithOptions(alosmap.S("report:weekly"), []string{"a", "b", "c"}, opts)

report, _ := m.Get(alosmap.S("report:weekly"))
fmt.Println(report.([]string)[0]) // a

_, _ = m.Load(alosmap.S("report:weekly"))
_, _ = m.Load(alosmap.S("report:weekly"))
stillThere := m.Has(alosmap.S("report:weekly"))
fmt.Println(stillThere) // true, one hit remains
```

### 13. `Peek`, `Get`, and `Has` on a hit-limited entry

```go
m := alosmap.New()
defer m.Close()

m.StoreWithHits(alosmap.S("coupon:A"), "50%-off", 1)

peeked, _ := m.Peek(alosmap.S("coupon:A"))
fmt.Println(peeked) // 50%-off

got, _ := m.Get(alosmap.S("coupon:A"))
fmt.Println(got) // 50%-off

fmt.Println(m.Has(alosmap.S("coupon:A"))) // false
_, ok := m.Load(alosmap.S("coupon:A"))
fmt.Println(ok) // false
```

### 14. `Range` across mixed key types with key inspection and early stop

```go
m := alosmap.New()
defer m.Close()

m.Store(alosmap.S("name"), "alice")
m.Store(alosmap.S("env"), "prod")
m.Store(alosmap.I(42), "answer")
m.Store(alosmap.I(-1), "negative")

visited := make([]string, 0, 2)
m.Range(func(key alosmap.Key, value any) bool {
	if key.IsString() {
		visited = append(visited, fmt.Sprintf("string:%s=%v", key.StringVal(), value))
	} else {
		visited = append(visited, fmt.Sprintf("int:%d=%v", key.Int64Val(), value))
	}
	return len(visited) < 2
})

fmt.Println(visited)
```

### 15. `Snapshot` as a copy that later writes do not change

`Snapshot` copies the entries with `Range`, so under concurrent writes it is not
atomic; once it returns, the slice is yours and later writes do not touch it.

```go
m := alosmap.New()
defer m.Close()

m.Store(alosmap.S("a"), 1)
m.Store(alosmap.S("b"), 2)

snap := m.Snapshot()

m.Store(alosmap.S("b"), 22)
m.Delete(alosmap.S("a"))
m.Store(alosmap.S("c"), 3)

for _, pair := range snap {
	fmt.Println(pair.Key.String(), pair.Value)
}

fmt.Println(m.Len()) // 2 in the live map, even though the snapshot still shows a + b
```

### 16. `Clear` plus `Stats` reset and reuse

```go
m := alosmap.New(alosmap.WithCapacity(10_000), alosmap.WithShardCount(32))
defer m.Close()

for i := 0; i < 2_000; i++ {
	m.Store(alosmap.S(fmt.Sprintf("item:%d", i)), i)
}

before := m.Stats()
fmt.Println(before.LiveEntries > 0, before.SlotCapacity > 0) // true true

m.Clear()
after := m.Stats()

fmt.Println(m.Len()) // 0
fmt.Println(after.LiveEntries) // 0
fmt.Println(after.Tombstones) // 0 or near-zero after rebuild

m.Store(alosmap.S("fresh"), 1)
fmt.Println(m.Len()) // 1
```

### 17. Builder pattern with `RecommendedShardCount`

```go
recommended := alosmap.RecommendedShardCount(250_000)

m := alosmap.NewBuilder().
	Capacity(250_000).
	Shards(recommended).
	LoadFactor(0.75).
	CleanupInterval(2 * time.Second).
	Build()
defer m.Close()

m.Store(alosmap.S("config:region"), "ap-southeast-2")
value, _ := m.Load(alosmap.S("config:region"))
stats := m.Stats()

fmt.Println(recommended)
fmt.Println(stats.Shards) // matches the builder input after normalization
fmt.Println(value) // ap-southeast-2
```

### 18. Explicit sizing with `WithCapacity`, `WithShardCount`, and `WithLoadFactor`

```go
m := alosmap.New(
	alosmap.WithCapacity(1_000_000),
	alosmap.WithShardCount(128),
	alosmap.WithLoadFactor(0.80),
	alosmap.WithCleanupInterval(time.Second),
)
defer m.Close()

for i := int64(0); i < 100_000; i++ {
	m.Store(alosmap.I(i), i*2)
}

stats := m.Stats()
fmt.Println(m.Len()) // 100000
fmt.Println(stats.Shards) // 128
fmt.Println(stats.LoadFactor > 0) // true
fmt.Println(stats.MaxShardLive > 0) // true
```

### 19. `Close` stops background cleanup but the map remains usable

```go
m := alosmap.New(alosmap.WithCleanupInterval(10 * time.Millisecond))

m.StoreWithTTL(alosmap.S("ephemeral"), "value", 20*time.Millisecond)
time.Sleep(30 * time.Millisecond)

_, ok := m.Load(alosmap.S("ephemeral"))
fmt.Println(ok) // false

m.Close()
m.Close() // idempotent

m.Store(alosmap.S("still-usable"), "after-close")
value, _ := m.Load(alosmap.S("still-usable"))
fmt.Println(value) // after-close

m.CleanupNow() // manual cleanup still works after Close
```

### 20. Concurrent readers and writers with a final `Range` summary

```go
m := alosmap.New(alosmap.WithCapacity(65_536))
defer m.Close()

var wg sync.WaitGroup
for worker := 0; worker < 8; worker++ {
	worker := worker
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 10_000; i++ {
			key := alosmap.S(fmt.Sprintf("worker:%d:item:%d", worker, i))
			m.Store(key, i)
			_, _ = m.Load(key)
		}
	}()
}
wg.Wait()

count := 0
m.Range(func(key alosmap.Key, value any) bool {
	count++
	return true
})

fmt.Println(m.Len()) // 80000
fmt.Println(count) // about 80000
```

### 21. Pointer values with an internal mutex-protected map and slice

```go
type ConnTracker struct {
	mu     sync.Mutex
	Counts map[string]int
	Recent []string
}

m := alosmap.New()
defer m.Close()

tracker := &ConnTracker{Counts: make(map[string]int)}
m.Store(alosmap.S("tracker"), tracker)

value, _ := m.Load(alosmap.S("tracker"))
t := value.(*ConnTracker)

t.mu.Lock()
t.Counts["10.0.0.1"]++
t.Counts["10.0.0.2"] += 2
t.Recent = append(t.Recent, "10.0.0.1", "10.0.0.2")
t.mu.Unlock()

m.Range(func(key alosmap.Key, value any) bool {
	tracker := value.(*ConnTracker)
	tracker.mu.Lock()
	fmt.Println(key.String(), tracker.Counts, tracker.Recent)
	tracker.mu.Unlock()
	return true
})
```

### 22. Producer-consumer metrics with direct pointer mutation and `StringSet`

```go
type Metrics struct {
	Total  atomic.Int64
	Errors atomic.Int64
	Bytes  atomic.Int64
	Status atomic.Value
}

m := alosmap.New()
defer m.Close()

metrics := &Metrics{}
metrics.Status.Store("warm")
m.Store(alosmap.S("api:/v1/users"), metrics)

value, _ := m.Load(alosmap.S("api:/v1/users"))
live := value.(*Metrics)
live.Total.Add(1)
live.Bytes.Add(1024)
live.Bytes.Add(-128)
live.Errors.Add(1)
alosmap.StringSet(&live.Status, "hot")

consumer, _ := m.Load(alosmap.S("api:/v1/users"))
current := consumer.(*Metrics)
fmt.Println(current.Total.Load(), current.Errors.Load(), current.Bytes.Load(), current.Status.Load())
```

### 23. Mixed string and int64 keys with key helper methods

```go
m := alosmap.New()
defer m.Close()

m.Store(alosmap.S("name"), "alice")
m.Store(alosmap.I(100), "hundred")
m.Store(alosmap.I(-1), "negative")

for _, key := range []alosmap.Key{alosmap.S("name"), alosmap.I(100), alosmap.I(-1)} {
	value, _ := m.Load(key)
	if key.IsString() {
		fmt.Println(key.StringVal(), key.Raw(), value)
	} else {
		fmt.Println(key.Int64Val(), key.String(), key.Raw(), value)
	}
}

m.Store(alosmap.S("100"), "string-hundred")
stringHundred, _ := m.Load(alosmap.S("100"))
intHundred, _ := m.Load(alosmap.I(100))
fmt.Println(stringHundred, intHundred) // string-hundred hundred
```

### 24. `WithValueCloner` with `MapCloner` and `SizedMapCloner`

```go
type UserConfig struct {
	Flags []string
}

func (c UserConfig) CloneForMapWithSize() (any, int64) {
	clone := UserConfig{Flags: append([]string(nil), c.Flags...)}
	return clone, int64(len(clone.Flags) * 16)
}

func main() {
	cloneValue := func(value any) (any, int64) {
		if sized, ok := value.(alosmap.SizedMapCloner); ok {
			return sized.CloneForMapWithSize()
		}
		if plain, ok := value.(alosmap.MapCloner); ok {
			return plain.CloneForMap(), 0
		}
		return value, 0
	}

	m := alosmap.New(alosmap.WithValueCloner(cloneValue))
	defer m.Close()

	cfg := UserConfig{Flags: []string{"blue", "beta"}}
	m.Store(alosmap.S("cfg:user:1"), cfg)
	cfg.Flags[0] = "mutated-outside"

	stored, _ := m.Load(alosmap.S("cfg:user:1"))
	copy := stored.(UserConfig)

	fmt.Println(copy.Flags[0]) // blue
	fmt.Println(m.Stats().TrackedValueBytes) // > 0 because the cloner returned a size
}
```

`MapCloner` and `SizedMapCloner` are interfaces for your own cloner function to check,
as above; the map itself only calls the function passed to `WithValueCloner`.

### 25. `MapEqualer` for semantic equality in `CompareAndSwap` and `CompareAndDelete`

```go
type Version struct {
	Generation int
	UpdatedAt  time.Time
}

func (v Version) EqualForMap(other any) bool {
	candidate, ok := other.(Version)
	return ok && candidate.Generation == v.Generation
}

func main() {
	m := alosmap.New()
	defer m.Close()

	m.Store(alosmap.S("schema"), Version{Generation: 1, UpdatedAt: time.Now()})

	swapped := m.CompareAndSwap(
		alosmap.S("schema"),
		Version{Generation: 1},
		Version{Generation: 2, UpdatedAt: time.Now()},
	)

	deleted := m.CompareAndDelete(alosmap.S("schema"), Version{Generation: 2})

	fmt.Println(swapped) // true
	fmt.Println(deleted) // true
}
```

### 26. Heterogeneous values: nil, bool, func, and channel

```go
m := alosmap.New()
defer m.Close()

m.Store(alosmap.S("feature:dark-mode"), true)
m.Store(alosmap.S("handler"), func(v int) int { return v * 2 })
m.Store(alosmap.S("notify"), make(chan string, 1))
m.Store(alosmap.S("optional"), nil)

flag, _ := m.Load(alosmap.S("feature:dark-mode"))
handlerValue, _ := m.Load(alosmap.S("handler"))
notifyValue, _ := m.Load(alosmap.S("notify"))
optional, ok := m.Load(alosmap.S("optional"))

fn := handlerValue.(func(int) int)
ch := notifyValue.(chan string)
ch <- "ready"

fmt.Println(flag, fn(21), <-ch, optional == nil, ok) // true 42 ready true true
```

### 27. Concurrent `LoadOrStore` of a singleton pointer

```go
type WorkerPool struct {
	Started atomic.Int64
	Name    atomic.Value
}

m := alosmap.New()
defer m.Close()

var wg sync.WaitGroup
for worker := 0; worker < 8; worker++ {
	worker := worker
	wg.Add(1)
	go func() {
		defer wg.Done()
		actual, _ := m.LoadOrStore(alosmap.S("pool:email"), &WorkerPool{})
		pool := actual.(*WorkerPool)
		pool.Started.Add(1)
		alosmap.StringSet(&pool.Name, fmt.Sprintf("email-%d", worker%2))
	}()
}
wg.Wait()

value, _ := m.Load(alosmap.S("pool:email"))
pool := value.(*WorkerPool)
fmt.Println(pool.Started.Load()) // 8
fmt.Println(pool.Name.Load()) // last stored name wins
```

### 28. Background cleanup, `CleanupNow`, and continued use after `Close`

```go
m := alosmap.New(alosmap.WithCleanupInterval(10 * time.Millisecond))

m.StoreWithTTL(alosmap.S("temp"), "data", 20*time.Millisecond)
time.Sleep(30 * time.Millisecond)

_, ok := m.Load(alosmap.S("temp"))
fmt.Println(ok) // false

statsBeforeClose := m.Stats()
fmt.Println(statsBeforeClose.CleanupRuns, statsBeforeClose.ExpiredDeletes)

m.Close()
m.Store(alosmap.S("after-close"), "still-works")
m.CleanupNow()

value, _ := m.Load(alosmap.S("after-close"))
fmt.Println(value) // still-works
```

### 29. `StringSet` for short-lived substrings stored inside pointer fields

```go
type Profile struct {
	Name atomic.Value
}

m := alosmap.New()
defer m.Close()

source := strings.Repeat("x", 1024) + "alice"
short := source[len(source)-5:]

profile := &Profile{}
m.Store(alosmap.S("user:1"), profile)

value, _ := m.Load(alosmap.S("user:1"))
live := value.(*Profile)
alosmap.StringSet(&live.Name, short)
source = ""

m.Range(func(key alosmap.Key, value any) bool {
	p := value.(*Profile)
	fmt.Println(key.String(), p.Name.Load())
	return true
})
```

### 30. Full lifecycle: store, mutate, `Range`, `Snapshot`, CAS, delete, cleanup, and stats

```go
type LedgerAccount struct {
	Balance atomic.Int64
	Label   atomic.Value
	Frozen  atomic.Int64
}

m := alosmap.New(alosmap.WithCapacity(1024), alosmap.WithShardCount(32))
defer m.Close()

for id := int64(1); id <= 3; id++ {
	acc := &LedgerAccount{}
	acc.Balance.Store(1_000 * id)
	acc.Label.Store(fmt.Sprintf("account-%d", id))
	m.Store(alosmap.I(id), acc)
}
m.Store(alosmap.S("batch:status"), "open")

fromValue, _ := m.Load(alosmap.I(1))
toValue, _ := m.Load(alosmap.I(2))
from := fromValue.(*LedgerAccount)
to := toValue.(*LedgerAccount)
from.Balance.Add(-500)
to.Balance.Add(500)
alosmap.StringSet(&from.Label, "account-1-debited")

_ = m.CompareAndSwap(alosmap.S("batch:status"), "open", "settled")
snapshot := m.Snapshot()

acct3, _ := m.Load(alosmap.I(3))
acct3.(*LedgerAccount).Frozen.Store(1)
m.Delete(alosmap.I(3))
m.CleanupNow()

total := int64(0)
m.Range(func(key alosmap.Key, value any) bool {
	if key.IsInt64() {
		total += value.(*LedgerAccount).Balance.Load()
	}
	return true
})

stats := m.Stats()
fmt.Println(len(snapshot)) // 4 entries: 3 accounts + batch status
fmt.Println(total) // 3000 after deleting account 3
fmt.Println(m.Len()) // 3 live entries after deleting account 3
fmt.Println(stats.LiveEntries) // 3
fmt.Println(m.Has(alosmap.I(3))) // false
```

### 31. `Compute` for atomic read-modify-write: counters, conditional updates, and refcounts

`Compute(key, fn)` reads the current value, runs `fn(old, loaded)`, and applies the
returned op — `UpdateOp` writes `new`, `DeleteOp` removes the key, `CancelOp` leaves it
untouched. The whole read-modify-write is atomic, so it is the right tool whenever the new
value depends on the old one (a plain `Store` can lose concurrent updates). `fn` runs
under the key's shard lock, so two `Compute` calls on one key never run `fn` at the same
time, and `fn` runs once per call unless a plain write such as `Store` changes the key
while it runs, in which case it runs again on the new value. `fn` must not read or write
the same map.

```go
hits := alosmap.NewTyped[string, int64]()

hits.Compute("/home", func(old int64, loaded bool) (int64, alosmap.ComputeOp) {
	return old + 1, alosmap.UpdateOp // loaded is false on first touch, old is 0
})
hits.Compute("/home", func(old int64, loaded bool) (int64, alosmap.ComputeOp) {
	return old + 1, alosmap.UpdateOp
})
n, _ := hits.Load("/home")
fmt.Println(n) // 2

version := alosmap.NewTyped[string, int64]()
version.Store("schema", 5)
incoming := int64(4)
version.Compute("schema", func(old int64, loaded bool) (int64, alosmap.ComputeOp) {
	if loaded && incoming <= old {
		return old, alosmap.CancelOp // stale write, skip without touching the map
	}
	return incoming, alosmap.UpdateOp
})
v, _ := version.Load("schema")
fmt.Println(v) // 5, the stale update was cancelled

refs := alosmap.NewTyped[string, int64]()
refs.Store("conn:1", 1)
post, ok := refs.Compute("conn:1", func(old int64, loaded bool) (int64, alosmap.ComputeOp) {
	if old <= 1 {
		return 0, alosmap.DeleteOp // last reference released, drop the entry
	}
	return old - 1, alosmap.UpdateOp
})
fmt.Println(post, ok, refs.Has("conn:1")) // 1 false false
```

## API Reference

### Construction

| Function | Description |
|---|---|
| `New(options ...Option) *Map` | Construct an any-value map with functional options |
| `NewBuilder() *Builder` | Construct an any-value map with the fluent builder |
| `RecommendedShardCount(expectedEntries int) int` | Reuse the package's shard heuristic for explicit sizing |
| `NewTyped[K comparable, V any](opts ...Option) *TypedMap[K,V]` | Construct a typed map (any `V`; values over 64 bytes allocate per update) |
| `NewTypedSized[K comparable, V any](capacity, shardCount int, opts ...Option) *TypedMap[K,V]` | Typed map with explicit sizing; a `shardCount` below 1 picks the default, positive values round up to a power of two, and both arguments take precedence over `WithCapacity` / `WithShardCount` |

`Builder` methods (each returns the `*Builder`): `Capacity(int)`, `Shards(int)`,
`LoadFactor(float64)`, `CleanupInterval(time.Duration)`, `ValueCloner(ValueCloneFunc)`,
`Prealloc(int)`, `MaxSize(int)` and `Clock(func() int64)`, matching the options below;
`Build() *Map` calls `New` with them. Options are values of type `Option`.

`TypedMap` accepts `WithCapacity`, `WithShardCount`, `WithLoadFactor`,
`WithCleanupInterval`, `WithoutCleanup`, `WithMaxSize`, `WithClock` and `WithPrealloc`
(the same as calling `Prealloc(chunk)`). `WithValueCloner` is accepted only when the value
type is an interface such as `any`; with a concrete value type the constructor panics.
Like the `any` map it runs a
**background cleaner by default** (5s) that reclaims expired / hit-exhausted
entries; the goroutine only starts once the first TTL/hit entry is stored, so a
typed map used purely as a plain map never spawns one. Pass `WithoutCleanup()`
to disable it, and call `Close()` to stop it. A typed map that becomes unreachable
without `Close()` stops its cleaner on its own: the goroutine holds only a weak
reference, so it does not keep the map alive.

### Options

| Option | Default | Description |
|---|---|---|
| `WithCapacity(n)` | 1024 (`NewTyped`: 64) | Expected number of live entries; sizing only, not a cap |
| `WithShardCount(n)` | 8 per GOMAXPROCS, rounded to a power of two (64–1 024) | Number of shards; positive values round up to a power of two, and `WithMaxSize` can lower the count |
| `WithLoadFactor(f)` | 0.72 | Target occupancy before growth (clamped to 0.50–0.90) |
| `WithCleanupInterval(d)` | 5s | Background cleanup cadence |
| `WithoutCleanup()` | - | Disable the background cleaner |
| `WithValueCloner(fn)` | pass-through | Install a write-time clone hook (`Map`, or a `TypedMap` with an interface value type) |
| `WithPrealloc(chunk)` / `Builder.Prealloc(chunk)` | built-in batches of 8 | Largest batch of entry nodes a shard allocates at once (both maps; on `TypedMap` the same as `Prealloc`) |
| `WithMaxSize(n)` | no cap | Cap the entry count. On `Map` it is one exact cap for the whole map (string and int64 keys share it); on `TypedMap` it is split evenly across shards. A full map or shard first drops an expired or used-up entry, then evicts the least recently written of a small sample. Reads do not count as writes |
| `WithClock(now)` | exact clock for deadlines, cached clock for checks | Replace the TTL clock with `now() int64` (monotonic nanoseconds); must be safe for concurrent use and must not block or panic |

### TypedMap Methods

`TypedMap` has the `any` map's API plus `ComputeWithOptions` and `ComputeKeepTTL`.
Plain `Load`, and `Store` updates of values up to 64 bytes, do not allocate. TTL
entries carry their deadline inline (see [TTL entries](#ttl-entries)); only
hit-limited entries allocate a small metadata record, so the hot path keeps the typed
map's speed.

| Item | Description |
|---|---|
| `tm.Store(k, v)` | Insert or replace; in-place update without allocation for values up to 64 bytes |
| `tm.Load(k) (V, bool)` | Lock-free read, returns `V` directly (consumes a hit) |
| `tm.Get(k) (V, bool)` | Alias of `Load` (consumes a hit) |
| `tm.Peek(k) (V, bool)` | Read without consuming a hit |
| `tm.Has(k) bool` | Liveness check, no hit consumed |
| `tm.Delete(k) (V, bool)` | Remove and return previous value |
| `tm.LoadOrStore(k, v) (V, bool)` | Return existing or insert |
| `tm.Swap(k, v) (V, bool)` | Replace, return previous |
| `tm.CompareAndSwap(k, old, new) bool` | Conditional replace; panics if `V` is not comparable |
| `tm.CompareAndDelete(k, old) bool` | Conditional delete; panics if `V` is not comparable |
| `alosmap.CompareAndSwap(tm, k, old, new)` / `CompareAndDelete(tm, k, old)` / `CompareAndSwapWithOptions(tm, k, old, new, opts)` | The same operations as package functions that require `V comparable` at compile time |
| `tm.Compute(k, fn) (V, bool)` | Atomic read-modify-write; `fn(old, loaded)` returns `(new, op)` where `op` is a `ComputeOp`: `UpdateOp`, `DeleteOp` or `CancelOp`. `fn` runs under the key's shard lock, so `Compute` calls on one key never overlap; it runs again only if a plain write changes the key meanwhile, and must not call the same map. The result has no TTL or hit limit |
| `tm.ComputeWithOptions(k, fn, EntryOptions)` | `Compute` that applies `EntryOptions` to the new value |
| `tm.ComputeKeepTTL(k, fn) (V, bool)` | `Compute` that keeps the key's current deadline and remaining hit budget; an absent or expired key is written without limits |
| `tm.StoreWithTTL(k, v, ttl)` | Insert with time-to-live |
| `tm.StoreWithHits(k, v, hits)` | Insert with a read budget |
| `tm.StoreWithTTLAndHits(k, v, ttl, hits)` | Insert with both limits |
| `tm.StoreWithOptions(k, v, EntryOptions)` | Insert applying `EntryOptions` |
| `tm.SetWithTTLAndHits(...)` | Alias of `StoreWithTTLAndHits` |
| `tm.LoadOrStoreWithOptions` / `SwapWithOptions` / `CompareAndSwapWithOptions` | Option-carrying variants |
| `tm.Range(func(K, V) bool)` | Lock-free iteration; return false to stop |
| `tm.RangePar(func(K, V) bool)` | Parallel iteration by up to `GOMAXPROCS` goroutines sharing the shards; the visitor must be safe for concurrent use; return false to stop |
| `tm.Snapshot() []TypedPair[K,V]` | Copy of the live pairs, built with `Range`; not atomic under concurrent writes |
| `tm.Len() int` | Entry count; expired or hit-exhausted entries are counted until cleanup removes them |
| `tm.Stats() TypedStats` | Occupancy figures, read from every slot (O(n)) |
| `tm.ShardCount() int` | Number of shards |
| `tm.Clear()` | Remove all entries |
| `tm.CleanupNow()` | Reclaim expired / hit-exhausted / tombstoned slots now |
| `tm.Close()` | Stop the background cleaner (idempotent; map stays usable) |
| `tm.Prealloc(chunk) *TypedMap[K,V]` | Set the per-shard entry batch size (fluent; a chunk below 1 becomes 1; call once before concurrent use) |

### TTL entries

- **Deadline inline.** A TTL entry stores its deadline in the entry itself, so
  `StoreWithTTL` on a key that is already live refreshes it with 0 allocations.
  New TTL keys are carved from per-shard chunks (8 entries by default, or the
  `Prealloc` size).
- **TTL writes lock.** Every TTL-carrying write takes the shard lock, and so does a
  plain write to a key that currently has a TTL; re-storing a key's current value with
  an equal or later deadline skips the lock. Reads stay lock-free, except a read
  that lands on an entry being replaced or removed at that instant, which waits for
  the lock.
- **First TTL store switches the layout.** The first `StoreWithTTL` (or any
  TTL-carrying variant) moves every shard of that map to the pointer-per-entry
  layout with a deadline word. It is a one-time cost proportional to the entries
  already in the map, and the map stays in that layout, so integer-keyed maps give
  up the inline flat layout once they hold a TTL. Plain `Store`/`Load` remain
  0-alloc afterwards.
- **Clock.** A deadline is taken from the runtime's exact monotonic clock when the
  entry is written, and checked against the cached monotonic clock from
  [`turbo`](https://github.com/guno1928/turbo), which is refreshed about every
  millisecond and never runs ahead of the exact clock. An entry never disappears
  before its TTL has elapsed. With spare CPU it disappears about 1 ms after; the
  refresh runs on an ordinary goroutine, so while every CPU is busy it can wait to be
  scheduled and expiry is later by that delay (up to 159 ms in a 2-hour stress test that
  kept every hardware thread busy several times over). Cleanup passes use the exact clock.
  `WithClock` replaces both with your own clock.
- **Concurrent refreshes.** When goroutines refresh the same key with different
  TTLs at the same time, the later deadline wins.
- **Plain writes clear the TTL.** `Store`, `Swap`, `CompareAndSwap` and `Compute`
  on a TTL key make it permanent.
- **`Len` counts until cleanup.** `Load`, `Has`, `Range` and `Snapshot` hide
  expired entries immediately; `Len` keeps counting them until the background
  cleaner, `CleanupNow`, or the shard's next growth removes them. Each shard tracks
  its earliest deadline, so a sweep skips shards with nothing due.
- **Hit budgets.** `StoreWithHits` and `StoreWithTTLAndHits` still use a small
  per-entry metadata allocation.

### Key Constructors and Methods

| Item | Description |
|---|---|
| `S(key string) Key` | Create a string key |
| `I(key int64) Key` | Create an int64 key |
| `key.String()` | Render a key as text |
| `key.IsString()` | Report whether the key is string-backed |
| `key.IsInt64()` | Report whether the key is int64-backed |
| `key.StringVal()` | Return the string value or `""` |
| `key.Int64Val()` | Return the int64 value or `0` |
| `key.Raw()` | Return the underlying `string` or `int64` as `any` |

### Entry and Clone Hooks

| Item | Description |
|---|---|
| `EntryOptions{TTL, Hits}` | Per-entry lifetime rules used by the options-based APIs |
| `ValueCloneFunc` | Write-time clone callback used by `WithValueCloner` |
| `MapCloner` | Optional interface you can honor inside your own clone function |
| `SizedMapCloner` | Clone interface that can also report tracked bytes |
| `MapEqualer` | Semantic equality hook used by `CompareAndSwap` and `CompareAndDelete` |

### Map Methods

| Method | Description |
|---|---|
| `Store(key, value)` | Write or overwrite a value |
| `StoreWithTTL(key, value, ttl)` | Write with a time-to-live |
| `StoreWithHits(key, value, hits)` | Write with a hit limit |
| `StoreWithTTLAndHits(key, value, ttl, hits)` | Write with both TTL and hit limit |
| `SetWithTTLAndHits(key, value, ttl, hits)` | Alias for `StoreWithTTLAndHits` |
| `StoreWithOptions(key, value, opts)` | General write API with `EntryOptions` |
| `Load(key) (any, bool)` | Read, consuming hits |
| `Get(key) (any, bool)` | Alias for `Load` |
| `Peek(key) (any, bool)` | Read without consuming hits |
| `Has(key) bool` | Existence check without consuming hits |
| `Delete(key) (any, bool)` | Remove a key and return the old value |
| `LoadOrStore(key, value) (any, bool)` | Read an existing value or install a new one |
| `LoadOrStoreWithOptions(key, value, opts)` | `LoadOrStore` plus `EntryOptions` |
| `Swap(key, value) (any, bool)` | Replace and return the old value |
| `SwapWithOptions(key, value, opts)` | `Swap` plus `EntryOptions` |
| `CompareAndSwap(key, old, new) bool` | Replace only when the current value matches |
| `CompareAndSwapWithOptions(key, old, new, opts)` | CAS plus `EntryOptions` |
| `CompareAndDelete(key, old) bool` | Delete only when the current value matches |
| `Compute(key, fn) (any, bool)` | Atomic read-modify-write with the same `fn` contract as `TypedMap.Compute`: `fn` runs under the key's shard lock; the result has no TTL or hit limit |
| `Range(func(Key, any) bool)` | Visit all live entries |
| `RangePar(func(Key, any) bool)` | Visit entries from up to `GOMAXPROCS` goroutines; the visitor must be safe for concurrent use; after it returns false, each other worker makes at most the one call it had already begun |
| `Snapshot() []Pair` | Copy the live entries into a slice, built with `Range`; not atomic under concurrent writes |
| `Len() int` | Entry count; expired or hit-exhausted entries are counted until cleanup removes them (call `CleanupNow` first for an exact count), and never more than the `WithMaxSize` cap |
| `Clear()` | Remove all entries and rebuild shard tables |
| `CleanupNow()` | Force a maintenance pass |
| `Stats() Stats` | Counters and memory estimates; walks every entry (O(n)) |
| `ShardCount() int` | Number of shards the map was built with, after normalization (including the lowering applied by `WithMaxSize`) |
| `Close()` | Stop the background cleanup goroutine; the map remains usable |

### Returned Types

| Type | Description |
|---|---|
| `Pair` | One `Snapshot` item with `Key` and `Value` fields |
| `Stats` | Counters and memory estimates for a `Map` |
| `TypedPair[K, V]` | One `TypedMap.Snapshot` item with `Key` and `Value` fields |
| `TypedStats` | `TypedMap` occupancy: `Shards`, `SlotCapacity`, `LiveEntries`, `UsedSlots`, `Tombstones`, `LoadFactor`, `Evictions` |
| `ComputeOp` | Result of a `Compute` callback: `UpdateOp`, `DeleteOp` or `CancelOp` |

### Helper Functions

| Function | Description |
|---|---|
| `StringSet(target *atomic.Value, value string)` | Clone a string and store it in an `atomic.Value` |

## Recommended Pattern: Store a Pointer Once, Then Mutate the Fields

If your values are naturally mutable state, the fastest pattern is:

1. Build a struct with `atomic` fields or an internal `sync.Mutex`.
2. Store a pointer to that struct in the map once.
3. `Load` the pointer and mutate the fields directly.

```go
type Stats struct {
	Count  atomic.Int64
	Bytes  atomic.Int64
	Status atomic.Value
	Live   atomic.Bool
}

m := alosmap.New()
defer m.Close()

stats := &Stats{}
stats.Status.Store("initial")
stats.Live.Store(true)
m.Store(alosmap.S("stats:api"), stats)

value, _ := m.Load(alosmap.S("stats:api"))
live := value.(*Stats)
live.Count.Add(1)
live.Bytes.Add(1024)
live.Bytes.Add(-256)
alosmap.StringSet(&live.Status, "updated")
live.Live.Store(false)

fmt.Println(live.Count.Load(), live.Bytes.Load(), live.Status.Load(), live.Live.Load())
```

That pattern is what the direct-pointer benchmarks measure. It avoids map-level write
overhead after the initial insert and lets your hot mutations ride on atomic or mutex
operations inside the pointed-to value.

## Requirements

- Go 1.26+
- No cgo
- Dependencies: [`github.com/zeebo/xxh3`](https://github.com/zeebo/xxh3) for
  hashing and [`github.com/guno1928/turbo`](https://github.com/guno1928/turbo) for
  the TTL clock. Importing alosmap starts turbo's clock goroutine, which updates a
  cached timestamp about once a millisecond.