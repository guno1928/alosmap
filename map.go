package alosmap

import (
	"math/bits"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"sync/atomic"
	"time"
)

const (
	defaultCapacity        = 1024
	defaultLoadFactor      = 0.72
	defaultShardMultiplier = 4
	defaultShardCount      = 32
	defaultShardsPerProc   = 4
	minSlabNodes           = 16
	defaultCleanupInterval = 5 * time.Second
	cleanerIdleCeiling     = defaultCleanupInterval
	largeScaleCapacity     = 1_000_000
	veryLargeScaleCapacity = 10_000_000
	massiveScaleCapacity   = 100_000_000
	maxAutoShards          = 1024
	minShardTargetEntries  = 128
	minBoundedShardEntries = 16
	minLoadFactor          = 0.50
	maxLoadFactor          = 0.90
)

type Option func(*config)

// ValueCloneFunc copies a value at write time and reports the bytes to track for it.
//
// The map may call it while it coordinates writes on a shard, so it must not read or
// write the same Map; doing so can deadlock when the shard needs to grow or shrink.
type ValueCloneFunc func(value any) (cloned any, trackedBytes int64)

// EntryOptions defines optional per-entry lifecycle controls for write operations
// such as StoreWithOptions, LoadOrStoreWithOptions, SwapWithOptions, and
// CompareAndSwapWithOptions.
//
// EntryOptions is a configuration struct. All fields are optional, the zero value is
// valid, and no field is required. When the zero value is used, the entry behaves
// like a normal persistent map value: it has no time-based expiration, no hit limit,
// and remains available until it is overwritten, explicitly deleted, cleared, or
// removed by some other map operation.
//
// Field behavior:
//
// TTL controls time-based expiration. Default: 0. Optional: yes. Valid values: any
// time.Duration. When TTL is greater than 0, the entry expires that far in the
// future relative to the write that created or replaced it. When TTL is 0 or
// negative, TTL-based expiration is disabled.
//
// Hits controls read-count expiration for Load and Get. Default: 0. Optional: yes.
// Valid values: any int64. When Hits is greater than 0, each successful Load or Get
// decrements the remaining budget and the entry is removed after the final allowed
// successful consuming read. When Hits is 0 or negative, hit limiting is disabled.
// Peek, Has, Range, Snapshot, Stats, and Delete do not consume hits.
//
// TTL and Hits may be combined. In that case, the entry becomes unavailable as soon
// as either limit is reached first.
//
// Example:
//
//	builder := alosmap.NewBuilder().
//		Capacity(50_000).
//		Shards(64).
//		LoadFactor(0.80).
//		CleanupInterval(2 * time.Second)
//	cache := builder.Build()
//	defer cache.Close()
//
//	sessionOptions := alosmap.EntryOptions{
//		TTL:  30 * time.Minute,
//		Hits: 5,
//	}
//	cache.StoreWithOptions(alosmap.S("session:42"), []byte("ready"), sessionOptions)
//
//	value, ok := cache.Load(alosmap.S("session:42"))
//	_ = value
//	_ = ok
type EntryOptions struct {
	TTL  time.Duration
	Hits int64
}

// Key represents a user-supplied map key.
//
// A Key can carry either a string or an int64 and is the only key type accepted by
// Map. Construct keys with S for string values and I for int64 values. Key is a
// small value type intended to be passed by value.
type Key struct {
	s     string
	i     int64
	isInt bool
}

// S constructs a Key from a string.
//
// Use S for natural application identifiers such as usernames, cache paths,
// request IDs, or composite text keys.
func S(key string) Key { return Key{s: key} }

// I constructs a Key from an int64.
//
// Use I when numeric identifiers are already available in int64 form and you want
// to avoid converting them to strings before accessing the map.
func I(key int64) Key { return Key{i: key, isInt: true} }

// String returns the human-readable form of the key.
//
// String returns the underlying string for string keys and the base-10 decimal
// representation for int64 keys. It is intended for logging, debugging, and
// diagnostic output.
func (k Key) String() string {
	if k.isInt {
		return strconv.FormatInt(k.i, 10)
	}
	return k.s
}

// IsString reports whether the key was created from a string.
func (k Key) IsString() bool { return !k.isInt }

// IsInt64 reports whether the key was created from an int64.
func (k Key) IsInt64() bool { return k.isInt }

// StringVal returns the string payload of the key.
//
// For string keys, StringVal returns the original string. For int64 keys, it
// returns the zero string. Use IsString when you need to distinguish those cases.
func (k Key) StringVal() string { return k.s }

// Int64Val returns the int64 payload of the key.
//
// For int64 keys, Int64Val returns the original integer. For string keys, it
// returns 0. Use IsInt64 when you need to distinguish those cases.
func (k Key) Int64Val() int64 { return k.i }

// Raw returns the underlying key value as either a string or an int64.
//
// This is useful when generic logging, formatting, or adapter code needs the raw
// user key without inspecting Key's internal representation directly.
func (k Key) Raw() any {
	if k.isInt {
		return k.i
	}
	return k.s
}

type MapCloner interface {
	CloneForMap() any
}

type SizedMapCloner interface {
	CloneForMapWithSize() (any, int64)
}

// MapEqualer lets a value define equality for CompareAndSwap and CompareAndDelete.
//
// EqualForMap may be called while the map coordinates writes on a shard, so it must not
// read or write the same Map; doing so can deadlock when the shard needs to grow or
// shrink.
type MapEqualer interface {
	EqualForMap(other any) bool
}

type config struct {
	capacity        int
	loadFactor      float64
	shardCount      int
	cleanupInterval time.Duration
	cloneValue      ValueCloneFunc
	hasCustomCloner bool
	prealloc        int
	maxSize         int
	clock           func() int64
}

// Builder incrementally configures a Map before construction.
//
// Builder is a user-facing configuration struct for callers who prefer a fluent,
// chainable setup style instead of passing functional options to New. Each setter
// records a requested value and returns the same Builder so calls can be chained.
// Build applies the same validation, normalization, and defaulting rules as New.
//
// Builder configuration fields:
//
// Capacity is optional. Default: 1024 expected live entries. Constraint: values less
// than 1 are normalized to the default. Capacity influences initial allocation and
// resize behavior only; it is not a hard maximum.
//
// Shards is optional. Default: 8 per GOMAXPROCS rounded up to a power of two, at least
// 64 and at most 1024. Constraint: positive values are rounded up to the next power of
// two; zero or negative values use the default.
//
// LoadFactor is optional. Default: 0.72. Constraint: values below 0.50 are clamped
// to 0.50 and values above 0.90 are clamped to 0.90.
//
// CleanupInterval is optional. Default: 5 seconds. Constraint: negative values are
// normalized to 0. A value of 0 disables the background cleanup goroutine.
//
// ValueCloner is optional. Default: pass-through storage with zero tracked value
// bytes. When provided, it is called at write time so mutable values can be cloned
// before publication and approximate value memory can be recorded in Stats.
//
// MaxSize is optional. Default: 0, meaning no cap. A positive value caps the number
// of entries as described by WithMaxSize.
//
// Clock is optional. Default: the default clock described by WithClock. A custom clock is used
// for TTL deadlines exactly as described by WithClock.
//
// Example:
//
//	cloneBytes := func(value any) (any, int64) {
//		payload := value.([]byte)
//		cloned := append([]byte(nil), payload...)
//		return cloned, int64(len(cloned))
//	}
//
//	cache := alosmap.NewBuilder().
//		Capacity(250_000).
//		Shards(128).
//		LoadFactor(0.78).
//		CleanupInterval(3 * time.Second).
//		ValueCloner(cloneBytes).
//		Build()
//	defer cache.Close()
type Builder struct {
	cfg config
}

// Pair represents one key-value item returned by Snapshot.
//
// Pair is primarily used when callers need a materialized slice view of the map for
// further processing, sorting, copying, or serialization.
type Pair struct {
	Key   Key
	Value any
}

// Stats is a point-in-time snapshot of aggregated operational counters and size
// estimates for a Map.
//
// Stats is observational data intended for monitoring, sizing, diagnostics, and
// performance tuning. In concurrent programs the map may change again immediately
// after Stats returns, so every field should be treated as approximate.
//
// Occupancy-related fields include Shards, SlotCapacity, LiveEntries, UsedSlots,
// Tombstones, LoadFactor, and MaxShardLive. Maintenance-related fields include
// ResizeCount, WriterSpins, CleanupRuns, CleanupSkips, ExpiredDeletes,
// HitDeletes, and Evictions, which counts entries removed to respect WithMaxSize.
// Memory-related fields include TrackedKeyBytes, TrackedValueBytes,
// EstimatedOverheadBytes, and EstimatedResidentBytes.
type Stats struct {
	Shards                 int
	SlotCapacity           int
	LiveEntries            int64
	UsedSlots              int64
	Tombstones             int64
	ResizeCount            int64
	WriterSpins            int64
	CleanupRuns            int64
	CleanupSkips           int64
	ExpiredDeletes         int64
	HitDeletes             int64
	Evictions              int64
	TrackedKeyBytes        int64
	TrackedValueBytes      int64
	EstimatedOverheadBytes int64
	EstimatedResidentBytes int64
	LoadFactor             float64
	MaxShardLive           int64
}

// Map is a concurrent map for string and int64 keys with lock-free reads for live
// entries, sharded write coordination, and built-in entry lifecycle controls.
//
// Map is designed for high-throughput read-heavy and mixed workloads where callers
// need more than a plain map or sync.Map, including conditional updates, TTL-based
// expiration, hit-limited entries, background cleanup, snapshots, and lightweight
// operational statistics.
//
// Keys are supplied through Key values created with S or I. Values are stored as any.
// By default the map stores the value exactly as supplied, including pointer values.
// If you need copy-on-write behavior for mutable data, provide a ValueCloneFunc when
// constructing the map.
//
// Map remains usable after Close. Close only stops the optional background cleanup
// goroutine.
type Map struct {
	strs   *TypedMap[string, any]
	ints   atomic.Pointer[TypedMap[int64, any]]
	cfg    config
	hooks  typedIfaceHooks
	budget *typedBudget
	closed atomic.Bool
}

// NewBuilder returns a Builder initialized with the package defaults.
//
// Use NewBuilder when you want fluent map configuration instead of passing options
// directly to New. The returned Builder starts with the same defaults that New uses.
func NewBuilder() *Builder {
	return &Builder{cfg: defaultConfig()}
}

// Capacity sets the expected live entry count used for initial sizing.
//
// This setting is optional. When left unset, Build uses the default of 1024. Values
// below 1 are normalized to that default. Capacity improves startup sizing and can
// reduce early resizes, but it does not impose a maximum entry count.
func (b *Builder) Capacity(capacity int) *Builder {
	b.cfg.capacity = capacity
	return b
}

// Shards sets the requested shard count for the map.
//
// This setting is optional. Positive values are rounded up to the next power of two.
// Zero and negative values tell Build to use the default described by WithShardCount.
// More shards can reduce cross-key write contention at the cost of extra overhead.
func (b *Builder) Shards(count int) *Builder {
	b.cfg.shardCount = count
	return b
}

// LoadFactor sets the target occupancy before a shard grows.
//
// This setting is optional. The default is 0.72. Values below 0.50 are clamped to
// 0.50 and values above 0.90 are clamped to 0.90. Higher values trade memory for
// denser tables; lower values trade space for shorter probe sequences.
func (b *Builder) LoadFactor(loadFactor float64) *Builder {
	b.cfg.loadFactor = loadFactor
	return b
}

// CleanupInterval sets the cadence of the background cleanup goroutine.
//
// This setting is optional. The default is 5 seconds. A value of 0 disables
// background cleanup entirely. Negative values are normalized to 0 during Build.
// Even when background cleanup is disabled, manual cleanup via CleanupNow remains
// available.
func (b *Builder) CleanupInterval(interval time.Duration) *Builder {
	b.cfg.cleanupInterval = interval
	return b
}

// ValueCloner installs a custom write-time cloning function.
//
// This setting is optional. By default the map stores values exactly as supplied.
// Provide a cloner when callers should never observe shared mutable state directly,
// or when Stats should include tracked value bytes for stored objects. A nil cloner
// falls back to the default pass-through behavior.
func (b *Builder) ValueCloner(cloner ValueCloneFunc) *Builder {
	b.cfg.cloneValue = cloner
	return b
}

// Prealloc enables chunked allocation of entry nodes and returns the Builder for
// chaining. Each shard allocates entry nodes in batches instead of one per
// insert, which lowers allocation overhead on insert-heavy maps.
//
// The default is 0, which keeps the map's built-in small batches. A positive value
// sets the largest batch size. A shard's first batch covers its share of Capacity,
// and later batches grow with the shard up to chunk nodes. Larger batches allocate
// less often, and the memory of a batch is not released until every node in it is
// gone.
//
// Example, batch 256 nodes:
//
//	m := alosmap.NewBuilder().Capacity(100_000).Prealloc(256).Build()
//
// Example, a larger batch for a long-lived, insert-heavy map:
//
//	m := alosmap.NewBuilder().Capacity(1_000_000).Prealloc(1024).Build()
func (b *Builder) Prealloc(chunk int) *Builder {
	b.cfg.prealloc = chunk
	return b
}

// MaxSize caps the number of entries the map holds and returns the Builder for
// chaining.
//
// This setting is optional. The default is 0, meaning no cap. Eviction and the
// possible lowering of the shard count follow WithMaxSize.
func (b *Builder) MaxSize(n int) *Builder {
	b.cfg.maxSize = n
	return b
}

// Clock replaces the clock used for TTL deadlines and returns the Builder for
// chaining.
//
// This setting is optional. now must follow the contract documented by WithClock. A
// nil now keeps the default clock described by WithClock.
func (b *Builder) Clock(now func() int64) *Builder {
	b.cfg.clock = now
	return b
}

// Build constructs a Map from the Builder configuration.
//
// Build applies the same defaults and normalization rules as New. Calling Build is
// equivalent to translating the recorded Builder state into the corresponding option
// list and passing that list to New.
func (b *Builder) Build() *Map {
	return New(
		WithCapacity(b.cfg.capacity),
		WithShardCount(b.cfg.shardCount),
		WithLoadFactor(b.cfg.loadFactor),
		WithCleanupInterval(b.cfg.cleanupInterval),
		WithValueCloner(b.cfg.cloneValue),
		WithPrealloc(b.cfg.prealloc),
		WithMaxSize(b.cfg.maxSize),
		WithClock(b.cfg.clock),
	)
}

// WithPrealloc returns an Option that enables chunked allocation of entry nodes.
//
// Each shard allocates entry nodes in batches and hands them out as keys are
// inserted. A shard's first batch covers its share of the capacity, and later
// batches grow with the shard up to chunk nodes. The default is 0, which keeps the
// map's built-in small batches; positive values set the largest batch size. It
// applies to New, NewTyped and NewTypedSized, and matches calling TypedMap.Prealloc.
//
// Example, batch 256 nodes:
//
//	m := alosmap.New(alosmap.WithCapacity(100_000), alosmap.WithPrealloc(256))
//
// Example, a larger batch for an insert-heavy map:
//
//	m := alosmap.New(alosmap.WithPrealloc(1024))
func WithPrealloc(chunk int) Option {
	return func(cfg *config) {
		cfg.prealloc = chunk
	}
}

// WithCapacity returns an Option that sets the expected live entry count for initial sizing.
//
// The option is optional. The default is 1024 when it is omitted. Values below 1 are
// normalized to that default. Capacity affects initial allocation and resize behavior,
// but it does not enforce an upper bound on the number of entries.
func WithCapacity(capacity int) Option {
	return func(cfg *config) {
		cfg.capacity = capacity
	}
}

// WithShardCount returns an Option that sets the requested shard count.
//
// The option is optional. Positive values are rounded up to the next power of two.
// Zero and negative values cause New to use the default of 8 shards per GOMAXPROCS,
// rounded up to a power of two, with a minimum of 64 and a maximum of 1024.
func WithShardCount(count int) Option {
	return func(cfg *config) {
		cfg.shardCount = count
	}
}

// WithMaxSize returns an Option that caps the number of entries the map holds.
//
// The whole map, string and int64 keys together, never holds more than n entries.
// When a new key arrives while the map is full, the map first removes an expired or
// used-up entry from the shard that receives the key, and otherwise evicts the entry
// that was written least recently among a small sample of that shard's entries; a
// shard with no entries of its own takes the victim from another shard instead.
// Reads do not count as writes, so a frequently read entry can still be evicted.
// Write times come from the map's clock, so with the default clock entries written
// within the same millisecond count as equally old. The shard count may be lowered,
// below WithShardCount too, so every shard can hold at least 16 entries on average.
// Values of 0 or less mean no cap, which is the default.
func WithMaxSize(n int) Option {
	return func(cfg *config) {
		cfg.maxSize = n
	}
}

// WithClock returns an Option that replaces the clock used for TTL deadlines.
//
// now must return a monotonic timestamp in nanoseconds, be safe for concurrent use,
// and never block or panic: the map may call it while holding an internal shard
// lock, and a panic there leaves that shard locked. TTLs are measured against it exactly,
// which makes it suitable for tests and simulated time. Any origin is valid, including
// zero and negative values, and a deadline that would reach math.MaxInt64 saturates to
// never expiring. A nil now keeps the default clock: a deadline is taken from the
// runtime's exact monotonic clock when the entry is written and checked against turbo's
// cached copy of that clock, which never runs ahead of it, so an entry never expires
// before its TTL has elapsed and may outlive it by the cache's refresh lag.
func WithClock(now func() int64) Option {
	return func(cfg *config) {
		cfg.clock = now
	}
}

// WithLoadFactor returns an Option that sets the target occupancy before a shard grows.
//
// The option is optional. The default is 0.72. Values are clamped into the inclusive
// range [0.50, 0.90].
func WithLoadFactor(loadFactor float64) Option {
	return func(cfg *config) {
		cfg.loadFactor = loadFactor
	}
}

// WithCleanupInterval returns an Option that sets the background cleanup interval.
//
// The option is optional. The default is 5 seconds. A value of 0 disables background
// cleanup. Negative values are normalized to 0. The cleaner starts with the first
// entry that carries a TTL or a hit limit. While passes find nothing to reclaim, the
// cleaner doubles its gap between passes up to the 5 second default, so a map that
// becomes unreachable without Close is still garbage collected and its cleaner exits.
func WithCleanupInterval(interval time.Duration) Option {
	return func(cfg *config) {
		cfg.cleanupInterval = interval
	}
}

// WithoutCleanup returns an Option that disables the background cleanup goroutine.
//
// This is a convenience alias for WithCleanupInterval(0).
func WithoutCleanup() Option {
	return func(cfg *config) {
		cfg.cleanupInterval = 0
	}
}

// WithValueCloner returns an Option that installs a custom write-time clone function.
//
// Use this option when mutable values should be copied before publication or when
// Stats should record approximate value memory for stored objects. A nil cloner falls
// back to pass-through storage. The cloner must not call back into the same Map, as
// documented on ValueCloneFunc, and must return nil or a value of the map's value type;
// any other value makes the write panic.
//
// NewTyped and NewTypedSized accept it only when the value type is an interface type
// such as any, and panic otherwise: a TypedMap with a concrete value type stores
// copies of its values and has no cloning step. A TypedMap does not report tracked
// value bytes in its Stats.
func WithValueCloner(cloner ValueCloneFunc) Option {
	return func(cfg *config) {
		cfg.cloneValue = cloner
	}
}

// New constructs a Map from the provided options.
//
// All options are optional. When omitted, New uses these defaults:
//
//	Capacity: 1024 expected live entries.
//	Shard count: 8 per GOMAXPROCS, rounded up to a power of two (64 to 1024).
//	Load factor: 0.72.
//	Cleanup interval: 5 seconds.
//	Value cloner: pass-through storage with zero tracked value bytes.
//	Max size: no cap.
//	Clock: exact monotonic time for TTL deadlines, turbo's cached monotonic clock for expiry checks.
//
// Option values are normalized before construction. Capacity values below 1 fall
// back to the default, shard counts are rounded to a power of two or default to 8 per GOMAXPROCS (64 to 1024),
// load factor is clamped to [0.50, 0.90], and negative cleanup intervals are treated
// as 0.
func New(options ...Option) *Map {
	cfg := defaultConfig()
	for _, option := range options {
		if option != nil {
			option(&cfg)
		}
	}
	settled := cfg
	settled.normalize()
	m := &Map{
		cfg:   cfg,
		hooks: typedIfaceHooks{cloneKeys: true, equal: valuesEqual},
	}
	if settled.hasCustomCloner {
		m.hooks.cloneValue = settled.cloneValue
		m.hooks.trackBytes = true
	}
	if settled.maxSize > 0 {
		m.budget = newTypedBudget(settled.maxSize)
	}
	m.strs = newMapEngine[string](m)
	return m
}

func newMapEngine[K comparable](m *Map) *TypedMap[K, any] {
	e := newTypedIface[K, any](m.cfg, m.hooks).withEngineStats()
	if m.cfg.prealloc > 0 {
		e.Prealloc(m.cfg.prealloc)
	}
	e.joinBudget(m.budget)
	return e
}

func (m *Map) intEngine() *TypedMap[int64, any] {
	if e := m.ints.Load(); e != nil {
		return e
	}
	return m.createIntEngine()
}

func (m *Map) createIntEngine() *TypedMap[int64, any] {
	fresh := newMapEngine[int64](m)
	if !m.ints.CompareAndSwap(nil, fresh) {
		fresh.leaveBudget()
		return m.ints.Load()
	}
	if m.closed.Load() {
		fresh.Close()
	}
	return fresh
}

func defaultConfig() config {
	return config{
		capacity:        defaultCapacity,
		loadFactor:      defaultLoadFactor,
		cleanupInterval: defaultCleanupInterval,
		cloneValue:      defaultCloneValue,
	}
}

func (cfg *config) normalize() {
	if cfg.capacity < 1 {
		cfg.capacity = defaultCapacity
	}
	cfg.loadFactor = min(max(cfg.loadFactor, minLoadFactor), maxLoadFactor)
	if cfg.shardCount <= 0 {
		cfg.shardCount = defaultShards()
	} else {
		cfg.shardCount = nextPowerOfTwo(cfg.shardCount)
	}
	if cfg.maxSize < 0 {
		cfg.maxSize = 0
	}
	if cfg.maxSize > 0 {
		cfg.shardCount = min(cfg.shardCount, floorPowerOfTwo(max(1, cfg.maxSize/minBoundedShardEntries)))
	}
	if cfg.cleanupInterval < 0 {
		cfg.cleanupInterval = 0
	}
	if cfg.cloneValue == nil {
		cfg.cloneValue = defaultCloneValue
	} else if reflect.ValueOf(cfg.cloneValue).Pointer() != reflect.ValueOf(defaultCloneValue).Pointer() {
		cfg.hasCustomCloner = true
	}
}

func defaultShards() int {
	return min(maxAutoShards, max(defaultShardCount, nextPowerOfTwo(runtime.GOMAXPROCS(0)*defaultShardsPerProc)))
}

func autoShardCount(capacity int) int {
	target := runtime.GOMAXPROCS(0) * defaultShardMultiplier
	switch {
	case capacity >= massiveScaleCapacity:
		target *= 16
	case capacity >= veryLargeScaleCapacity:
		target *= 8
	case capacity >= largeScaleCapacity:
		target *= 4
	}
	target = min(max(target, 1), maxAutoShards, max(1, capacity/minShardTargetEntries))
	return floorPowerOfTwo(target)
}

// RecommendedShardCount returns the shard count heuristic for the supplied expected entry count.
//
// Use this helper when you want to choose an explicit shard count but still follow
// the package's built-in sizing heuristic. Values below 1 are treated as 1.
func RecommendedShardCount(expectedEntries int) int {
	return autoShardCount(max(expectedEntries, 1))
}

type cleanerPace struct {
	gap     int64
	wait    int64
	ceiling int64
}

func newCleanerPace(interval time.Duration) cleanerPace {
	return cleanerPace{gap: 1, ceiling: max(1, int64(cleanerIdleCeiling/interval))}
}

func (p *cleanerPace) skip() bool {
	if p.wait == 0 {
		return false
	}
	p.wait--
	return true
}

func (p *cleanerPace) record(reclaimed bool) {
	if reclaimed {
		p.gap = 1
	} else {
		p.gap = min(p.gap*2, p.ceiling)
	}
	p.wait = p.gap - 1
}

// Close stops the background cleanup goroutine, if one was started.
//
// Close is safe to call multiple times. It does not invalidate the map, clear any
// entries, or prevent future reads and writes. Its only effect is stopping automatic
// background cleanup.
func (m *Map) Close() {
	m.closed.Store(true)
	m.strs.Close()
	if e := m.ints.Load(); e != nil {
		e.Close()
	}
}

// Store writes value at key using the default entry behavior.
//
// Store creates or replaces the entry at key with no TTL and no hit limit. If the key
// already exists, the previous live value is replaced. Unless the map was constructed
// with a ValueCloneFunc, the supplied value is stored by reference exactly as given.
func (m *Map) Store(key Key, value any) {
	if m.hooks.cloneValue != nil {
		m.StoreWithOptions(key, value, EntryOptions{})
		return
	}
	if key.isInt {
		m.intEngine().ifaceStoreKey(key.i, value)
		return
	}
	m.strs.ifaceStoreKey(key.s, value)
}

// StoreWithTTL writes value at key and applies time-based expiration.
//
// When ttl is greater than 0, the entry expires that far in the future relative to
// this write. When ttl is 0 or negative, the entry behaves like Store and does not
// expire by time.
func (m *Map) StoreWithTTL(key Key, value any, ttl time.Duration) {
	m.StoreWithOptions(key, value, EntryOptions{TTL: ttl})
}

// StoreWithHits writes value at key and applies a hit limit.
//
// Hits greater than 0 allow that many successful consuming reads through Load or Get
// before the entry is removed. Hits equal to 0 or less disable hit limiting.
func (m *Map) StoreWithHits(key Key, value any, hits int64) {
	m.StoreWithOptions(key, value, EntryOptions{Hits: hits})
}

// StoreWithTTLAndHits writes value at key with both TTL and hit-limit behavior.
//
// TTL and Hits follow the same rules documented by EntryOptions. The entry becomes
// unavailable when either limit is reached first.
func (m *Map) StoreWithTTLAndHits(key Key, value any, ttl time.Duration, hits int64) {
	m.StoreWithOptions(key, value, EntryOptions{TTL: ttl, Hits: hits})
}

// SetWithTTLAndHits writes value at key with both TTL and hit-limit behavior.
//
// This is a naming alias for StoreWithTTLAndHits for callers who prefer Set-style
// API naming. Its behavior is identical.
func (m *Map) SetWithTTLAndHits(key Key, value any, ttl time.Duration, hits int64) {
	m.StoreWithTTLAndHits(key, value, ttl, hits)
}

// StoreWithOptions writes value at key and applies the supplied EntryOptions.
//
// This is the most general write API for creating or replacing a value. Passing the
// zero value of EntryOptions produces the same behavior as Store.
func (m *Map) StoreWithOptions(key Key, value any, options EntryOptions) {
	if key.isInt {
		m.intEngine().StoreWithOptions(key.i, value, options)
		return
	}
	m.strs.StoreWithOptions(key.s, value, options)
}

// Load returns the current live value for key.
//
// Load is the primary consuming read operation. For hit-limited entries, each
// successful Load consumes one remaining hit. Expired entries and exhausted
// hit-limited entries are treated as absent and return ok false.
func (m *Map) Load(key Key) (any, bool) {
	if key.isInt {
		if e := m.ints.Load(); e != nil {
			v, state := e.ifaceRead(key.i, true, true)
			return v, state == typedStateLive
		}
		return nil, false
	}
	if !typedInlineText(len(key.s)) {
		return m.strs.Load(key.s)
	}
	v, state := m.strs.ifaceRead(key.s, true, true)
	return v, state == typedStateLive
}

// Get returns the current live value for key.
//
// Get is a naming alias for Load and has identical behavior, including hit
// consumption for hit-limited entries.
func (m *Map) Get(key Key) (any, bool) {
	return m.Load(key)
}

// Peek returns the current live value for key without consuming hits.
//
// Peek is useful for inspection code that should not advance hit-limited entries.
// Expired and exhausted entries are treated as absent, just as they are for Load.
func (m *Map) Peek(key Key) (any, bool) {
	if key.isInt {
		if e := m.ints.Load(); e != nil {
			v, state := e.ifaceRead(key.i, false, true)
			return v, state == typedStateLive
		}
		return nil, false
	}
	if !typedInlineText(len(key.s)) {
		return m.strs.Peek(key.s)
	}
	v, state := m.strs.ifaceRead(key.s, false, true)
	return v, state == typedStateLive
}

// Has reports whether key currently resolves to a live entry.
//
// Has does not consume hits and is equivalent to discarding the value returned by
// Peek.
func (m *Map) Has(key Key) bool {
	if key.isInt {
		e := m.ints.Load()
		if e == nil {
			return false
		}
		_, state := e.ifaceRead(key.i, false, true)
		return state == typedStateLive
	}
	if !typedInlineText(len(key.s)) {
		return m.strs.Has(key.s)
	}
	_, state := m.strs.ifaceRead(key.s, false, true)
	return state == typedStateLive
}

// Delete removes key and returns the previous live value when present.
//
// If the key is absent, expired, or already exhausted, Delete returns nil and false.
func (m *Map) Delete(key Key) (any, bool) {
	if key.isInt {
		if e := m.ints.Load(); e != nil {
			return e.Delete(key.i)
		}
		return nil, false
	}
	return m.strs.Delete(key.s)
}

// LoadOrStore returns the existing live value for key or stores value when the key is absent.
//
// When the key already resolves to a live entry, LoadOrStore returns that value and
// loaded true. Otherwise it stores the supplied value with default behavior and
// returns the stored value with loaded false.
func (m *Map) LoadOrStore(key Key, value any) (any, bool) {
	if key.isInt {
		e := m.intEngine()
		if v, state := e.ifaceRead(key.i, false, false); state == typedStateLive {
			return v, true
		}
		return e.LoadOrStore(key.i, value)
	}
	if !typedInlineText(len(key.s)) {
		return m.strs.LoadOrStore(key.s, value)
	}
	if v, state := m.strs.ifaceRead(key.s, false, false); state == typedStateLive {
		return v, true
	}
	return m.strs.LoadOrStore(key.s, value)
}

// LoadOrStoreWithOptions returns the existing live value for key or stores value with EntryOptions.
//
// If the current entry is expired or already exhausted, it is treated as absent and a
// replacement may be installed using the supplied options.
func (m *Map) LoadOrStoreWithOptions(key Key, value any, options EntryOptions) (any, bool) {
	if key.isInt {
		return m.intEngine().LoadOrStoreWithOptions(key.i, value, options)
	}
	return m.strs.LoadOrStoreWithOptions(key.s, value, options)
}

// Swap atomically replaces the value for key and returns the previous live value when present.
//
// The replacement entry uses the default behavior of no TTL and no hit limit. If the
// key was absent, Swap stores the new value and returns nil, false.
func (m *Map) Swap(key Key, value any) (any, bool) {
	if key.isInt {
		return m.intEngine().ifaceSwapKey(key.i, value)
	}
	return m.strs.ifaceSwapKey(key.s, value)
}

// SwapWithOptions atomically replaces the value for key and applies EntryOptions to the replacement.
//
// When a live value exists, SwapWithOptions returns that previous value with true.
// When the key is absent, it installs the replacement and returns nil, false.
func (m *Map) SwapWithOptions(key Key, value any, options EntryOptions) (any, bool) {
	if key.isInt {
		return m.intEngine().SwapWithOptions(key.i, value, options)
	}
	return m.strs.SwapWithOptions(key.s, value, options)
}

// CompareAndSwap replaces the current value only when it matches oldValue.
//
// Value comparison uses the package's equality rules, including MapEqualer support
// and built-in handling for several slice and map forms. The replacement uses the
// default entry behavior with no TTL and no hit limit.
func (m *Map) CompareAndSwap(key Key, oldValue any, newValue any) bool {
	if key.isInt {
		if e := m.ints.Load(); e != nil {
			return e.CompareAndSwap(key.i, oldValue, newValue)
		}
		return false
	}
	return m.strs.CompareAndSwap(key.s, oldValue, newValue)
}

// Compute atomically reads, transforms, and writes the value for key.
//
// fn receives the current live value and whether one was loaded, and returns the new
// value with UpdateOp to store it, DeleteOp to remove the key, or CancelOp to leave
// the map unchanged. Compute returns the stored value and true after UpdateOp, the
// removed value and false after DeleteOp, and the current value and whether one was
// loaded after CancelOp.
//
// fn runs while Compute holds the key's shard lock, so Compute calls on the same key
// never overlap, and fn runs once per call when only Compute writes the key. A plain
// write such as Store does not wait for the lock; if one changes the key while fn
// runs, fn runs again on the new value, so any side effect in fn must be safe to
// repeat in that case. fn must not read or write the same Map; doing so can deadlock.
func (m *Map) Compute(key Key, fn func(oldValue any, loaded bool) (newValue any, op ComputeOp)) (any, bool) {
	if key.isInt {
		return m.intEngine().Compute(key.i, fn)
	}
	return m.strs.Compute(key.s, fn)
}

// CompareAndSwapWithOptions replaces the current value only when it matches oldValue and applies EntryOptions to the replacement.
//
// It returns true only when the key currently resolves to a live value and that value
// compares equal to oldValue under the package's equality rules.
func (m *Map) CompareAndSwapWithOptions(key Key, oldValue any, newValue any, options EntryOptions) bool {
	if key.isInt {
		if e := m.ints.Load(); e != nil {
			return e.CompareAndSwapWithOptions(key.i, oldValue, newValue, options)
		}
		return false
	}
	return m.strs.CompareAndSwapWithOptions(key.s, oldValue, newValue, options)
}

// CompareAndDelete removes key only when the current value matches oldValue.
//
// It returns true when the key exists, resolves to a live value, and that value
// compares equal to oldValue under the package's equality rules.
func (m *Map) CompareAndDelete(key Key, oldValue any) bool {
	if key.isInt {
		if e := m.ints.Load(); e != nil {
			return e.CompareAndDelete(key.i, oldValue)
		}
		return false
	}
	return m.strs.CompareAndDelete(key.s, oldValue)
}

// Len returns the number of entries the map currently counts as stored.
//
// Len excludes deleted and evicted entries. An entry whose TTL has passed or whose hit
// limit is used up stays counted until a write, eviction, or cleanup pass removes it,
// so Len can briefly exceed the number of entries Range would visit. Call CleanupNow
// first when an exact count is needed.
func (m *Map) Len() int {
	n := m.strs.Len()
	if e := m.ints.Load(); e != nil {
		n += e.Len()
	}
	return int(m.withinBudget(int64(n)))
}

func (m *Map) withinBudget(entries int64) int64 {
	if m.budget == nil {
		return entries
	}
	return min(entries, m.budget.limit)
}

// ShardCount returns the number of shards the map was built with.
//
// The count is fixed at construction. It reflects normalization, including the
// lowering applied by WithMaxSize.
func (m *Map) ShardCount() int {
	return m.strs.ShardCount()
}

// Clear removes all keys from the map and resets shard tables toward their initial size.
//
// Clear keeps the map fully usable for future operations. It does not stop the
// background cleaner and does not change the map's construction options.
func (m *Map) Clear() {
	m.strs.Clear()
	m.strs.CleanupNow()
	if e := m.ints.Load(); e != nil {
		e.Clear()
		e.CleanupNow()
	}
}

// CleanupNow forces an immediate maintenance pass across all shards.
//
// CleanupNow removes expired entries, removes exhausted hit-limited entries, and may
// rebuild shard tables to reclaim space or reduce tombstones. Expiry is judged against
// the exact clock rather than the cached one reads use, so every entry whose TTL had
// elapsed when the pass started is removed.
func (m *Map) CleanupNow() {
	m.strs.CleanupNow()
	if e := m.ints.Load(); e != nil {
		e.CleanupNow()
	}
}

// Snapshot returns a flat slice containing the map's current live entries.
//
// Snapshot is built from Range and therefore has the same eventual-consistency
// behavior under concurrent writes. The returned slice is suitable for sorting,
// copying, or further offline processing.
func (m *Map) Snapshot() []Pair {
	pairs := make([]Pair, 0, m.Len())
	m.Range(func(key Key, value any) bool {
		pairs = append(pairs, Pair{Key: key, Value: value})
		return true
	})
	return pairs
}

// Stats returns a point-in-time snapshot of aggregated operational metrics.
//
// The returned values are useful for observability, sizing validation, benchmarking,
// and debugging. Because the map may be changing concurrently, the snapshot is
// approximate rather than transactional.
func (m *Map) Stats() Stats {
	stats := Stats{Shards: m.strs.ShardCount()}
	stats.add(m.strs.engineStats(), m.strs.Stats())
	if e := m.ints.Load(); e != nil {
		stats.add(e.engineStats(), e.Stats())
	}
	stats.LiveEntries = m.withinBudget(stats.LiveEntries)
	if stats.SlotCapacity > 0 {
		stats.LoadFactor = float64(stats.LiveEntries) / float64(stats.SlotCapacity)
	}
	stats.EstimatedResidentBytes = stats.TrackedKeyBytes + stats.TrackedValueBytes + stats.EstimatedOverheadBytes
	return stats
}

func (s *Stats) add(e typedEngineStats, t TypedStats) {
	s.SlotCapacity += e.slotCapacity
	s.LiveEntries += e.liveEntries
	s.UsedSlots += t.UsedSlots
	s.Tombstones += t.Tombstones
	s.ResizeCount += e.resizes
	s.WriterSpins += e.writerSpins
	s.CleanupRuns += e.cleanupRuns
	s.CleanupSkips += e.cleanupSkips
	s.ExpiredDeletes += e.expiredDeletes
	s.HitDeletes += e.hitDeletes
	s.Evictions += e.evictions
	s.TrackedKeyBytes += e.trackedKeyBytes
	s.TrackedValueBytes += e.trackedValueBytes
	s.EstimatedOverheadBytes += e.overheadBytes
	s.MaxShardLive = max(s.MaxShardLive, e.maxShardLive)
}

func defaultCloneValue(value any) (any, int64) {
	return value, 0
}

func valuesEqual(left any, right any) bool {
	if left == nil || right == nil {
		return left == right
	}
	if equaler, ok := left.(MapEqualer); ok {
		return equaler.EqualForMap(right)
	}
	if equaler, ok := right.(MapEqualer); ok {
		return equaler.EqualForMap(left)
	}

	switch leftValue := left.(type) {
	case []byte:
		rightValue, ok := right.([]byte)
		return ok && slices.Equal(leftValue, rightValue)
	case []string:
		rightValue, ok := right.([]string)
		return ok && slices.Equal(leftValue, rightValue)
	case []int:
		rightValue, ok := right.([]int)
		return ok && slices.Equal(leftValue, rightValue)
	case []int64:
		rightValue, ok := right.([]int64)
		return ok && slices.Equal(leftValue, rightValue)
	case []uint64:
		rightValue, ok := right.([]uint64)
		return ok && slices.Equal(leftValue, rightValue)
	case []bool:
		rightValue, ok := right.([]bool)
		return ok && slices.Equal(leftValue, rightValue)
	case []float64:
		rightValue, ok := right.([]float64)
		return ok && slices.Equal(leftValue, rightValue)
	case []rune:
		rightValue, ok := right.([]rune)
		return ok && slices.Equal(leftValue, rightValue)
	case []any:
		rightValue, ok := right.([]any)
		if !ok || len(leftValue) != len(rightValue) {
			return false
		}
		for index := range leftValue {
			if !valuesEqual(leftValue[index], rightValue[index]) {
				return false
			}
		}
		return true
	case map[string]string:
		rightValue, ok := right.(map[string]string)
		if !ok || len(leftValue) != len(rightValue) {
			return false
		}
		for key, value := range leftValue {
			if rightValue[key] != value {
				return false
			}
		}
		return true
	case map[string]int:
		rightValue, ok := right.(map[string]int)
		if !ok || len(leftValue) != len(rightValue) {
			return false
		}
		for key, value := range leftValue {
			if rightValue[key] != value {
				return false
			}
		}
		return true
	case map[string]any:
		rightValue, ok := right.(map[string]any)
		if !ok || len(leftValue) != len(rightValue) {
			return false
		}
		for key, value := range leftValue {
			rightItem, exists := rightValue[key]
			if !exists || !valuesEqual(value, rightItem) {
				return false
			}
		}
		return true
	}

	return safeComparableEqual(left, right)
}

func safeComparableEqual(left any, right any) (equal bool) {
	defer func() {
		if recover() != nil {
			equal = false
		}
	}()
	return left == right
}

func nextPowerOfTwo(value int) int {
	if value <= 1 {
		return 1
	}
	return 1 << bits.Len(uint(value-1))
}

func floorPowerOfTwo(value int) int {
	if value <= 1 {
		return 1
	}
	return 1 << (bits.Len(uint(value)) - 1)
}

func divideRoundUp(value int, divisor int) int {
	if divisor <= 0 {
		return value
	}
	return (value + divisor - 1) / divisor
}

func maxInt(left int, right int) int {
	if left > right {
		return left
	}
	return right
}
