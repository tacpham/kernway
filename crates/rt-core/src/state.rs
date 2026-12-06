//! Shard-local state — keeping shared data off the request path's locks
//! ([KEP-0010]).
//!
//! A request lives on one shard, but framework state (sessions, rate-limit
//! buckets, caches, connection pools) is reached from every shard. Behind one
//! `Mutex`/`RwLock` that state makes the cores queue for each other: even a
//! read lock writes its reader count, so its cache line bounces between every
//! core that reads. Three primitives cover the shapes that state comes in:
//!
//! - [`PerShard<T>`] — each shard (thread) its own `T`; nobody else sees it.
//!   Connection pools, buffers, local counters.
//! - [`SharedMap<K, V>`] — one globally consistent map. Writes take a striped
//!   lock; reads are answered from a per-shard index of the entries without
//!   taking a lock or writing shared memory. Sessions, bans, cache entries,
//!   rate-limit buckets.
//! - [`Snapshot<T>`] — one value that rarely changes. Readers pay one atomic
//!   load while it is stable. Key sets, reloaded configuration.
//!
//! (Work that must be serialised in one place goes to its owner shard through
//! a mesh of [`mailbox`](mod@crate::mailbox)es instead.)
//!
//! "Shard" here means "thread": the primitives work on any thread, and on a
//! shard thread the two are the same. No `unsafe` in this module.
//!
//! [KEP-0010]: https://github.com/tacpham/kernway/blob/main/docs/kep/0010-shard-local-state.md

use std::any::Any;
use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;
use std::hash::{BuildHasher, Hash, RandomState};
use std::marker::PhantomData;
use std::ops::Deref;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// A value alone on its own 128-byte cache-line pair (Apple Silicon lines are
/// 128 bytes, and x86's adjacent-line prefetcher pulls 64-byte lines in pairs).
#[repr(align(128))]
#[derive(Default)]
struct Padded<T>(T);

/// Lock a mutex, recovering the data from a poisoned one: a panic elsewhere
/// must not take every later request down with it.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

// ---------------------------------------------------------------------------
// PerShard
// ---------------------------------------------------------------------------

/// Slot ids, reused after a `PerShard` drops; generations are never reused.
struct SlotIds {
    free: Vec<usize>,
    next: usize,
}

// Lock: taken when a PerShard is created or dropped (startup, shutdown),
// never when one is read.
static SLOT_IDS: Mutex<SlotIds> = Mutex::new(SlotIds {
    free: Vec::new(),
    next: 0,
});
static GENERATION: AtomicU64 = AtomicU64::new(1);

type Slot = Option<(u64, Rc<dyn Any>)>;

thread_local! {
    /// This thread's values, indexed by slot id, tagged with the generation of
    /// the `PerShard` that made them.
    static SLOTS: RefCell<Vec<Slot>> = const { RefCell::new(Vec::new()) };
}

/// Each shard (thread) its own `T`, built lazily by a factory the first time
/// that thread asks.
///
/// `PerShard<T>` is `Send + Sync` whatever `T` is — the `T`s themselves never
/// leave the thread that built them. [`get`](Self::get) hands out an `Rc<T>`,
/// which is `!Send`, so a value cannot be smuggled to another shard. Put a
/// `RefCell`/`Cell` inside `T` for mutation.
///
/// ```
/// use rt_core::state::PerShard;
/// use std::cell::RefCell;
///
/// let idle: PerShard<RefCell<Vec<u32>>> = PerShard::new(|| RefCell::new(Vec::new()));
/// idle.get().borrow_mut().push(7);
/// assert_eq!(idle.get().borrow_mut().pop(), Some(7));
///
/// // Another thread has its own, empty one.
/// std::thread::scope(|s| {
///     s.spawn(|| assert!(idle.get().borrow().is_empty()));
/// });
/// ```
pub struct PerShard<T: 'static> {
    id: usize,
    generation: u64,
    init: Box<dyn Fn() -> T + Send + Sync>,
    _t: PhantomData<fn() -> T>,
}

impl<T: 'static> PerShard<T> {
    /// A per-shard value built on each thread by `init`.
    pub fn new(init: impl Fn() -> T + Send + Sync + 'static) -> Self {
        let id = {
            let mut ids = lock(&SLOT_IDS);
            ids.free.pop().unwrap_or_else(|| {
                ids.next += 1;
                ids.next - 1
            })
        };
        Self {
            id,
            generation: GENERATION.fetch_add(1, Ordering::Relaxed),
            init: Box::new(init),
            _t: PhantomData,
        }
    }

    /// This thread's value, built on first use.
    pub fn get(&self) -> Rc<T> {
        let hit = SLOTS
            .try_with(|slots| match slots.borrow().get(self.id) {
                Some(Some((generation, value))) if *generation == self.generation => {
                    Some(Rc::clone(value))
                }
                _ => None,
            })
            .ok()
            .flatten();
        let value = match hit {
            Some(value) => value,
            None => self.build(),
        };
        // The slot holds only values this `PerShard` (same generation) built.
        value
            .downcast::<T>()
            .unwrap_or_else(|_| unreachable!("a PerShard slot holds a foreign type"))
    }

    #[cold]
    fn build(&self) -> Rc<dyn Any> {
        // Built with no registry borrow held: the factory may use other
        // `PerShard`s.
        let fresh: Rc<dyn Any> = Rc::new((self.init)());
        let stale = SLOTS.try_with(|slots| {
            let mut slots = slots.borrow_mut();
            if slots.len() <= self.id {
                slots.resize_with(self.id + 1, || None);
            }
            slots[self.id].replace((self.generation, Rc::clone(&fresh)))
        });
        // A previous owner's value is dropped after the borrow ends, so its
        // `Drop` may touch the registry too. During thread teardown the
        // registry is gone and the value simply is not cached.
        drop(stale);
        fresh
    }
}

impl<T: 'static> Drop for PerShard<T> {
    fn drop(&mut self) {
        // Values other threads still hold under this id are replaced (and
        // dropped, on their own thread) when a successor with a newer
        // generation first touches the slot, or when the thread exits.
        lock(&SLOT_IDS).free.push(self.id);
    }
}

impl<T: 'static> fmt::Debug for PerShard<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PerShard")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

// ---------------------------------------------------------------------------
// SharedMap
// ---------------------------------------------------------------------------

/// One value of a [`SharedMap`], shared by every shard that has read it.
///
/// Immutable once inserted — replacing a key inserts a new entry and marks
/// this one [removed](Self::is_removed). A value that must change in place on
/// the request path (a rate-limit bucket) carries its own atomics.
pub struct Entry<V> {
    value: V,
    removed: AtomicBool,
}

impl<V> Entry<V> {
    /// Whether this entry has since been replaced or removed from its map.
    pub fn is_removed(&self) -> bool {
        self.removed.load(Ordering::Acquire)
    }

    fn mark_removed(&self) {
        self.removed.store(true, Ordering::Release);
    }
}

impl<V> Deref for Entry<V> {
    type Target = V;
    fn deref(&self) -> &V {
        &self.value
    }
}

impl<V: fmt::Debug> fmt::Debug for Entry<V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Entry")
            .field("value", &self.value)
            .field("removed", &self.is_removed())
            .finish()
    }
}

// Lock: a SharedMap stripe is locked on inserts, removals and a shard's
// first look at a key; hits after that come from the shard's own index.
type Stripe<K, V> = Padded<Mutex<HashMap<K, Arc<Entry<V>>>>>;

/// This shard's view of a [`SharedMap`]: the entries it has read.
struct Index<K, V> {
    entries: HashMap<K, Arc<Entry<V>>>,
    /// Sweep removed entries once the index reaches this size (amortised O(1)).
    sweep_at: usize,
}

const MIN_SWEEP: usize = 64;

impl<K: Hash + Eq, V> Index<K, V> {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            sweep_at: MIN_SWEEP,
        }
    }

    fn remember(&mut self, key: K, entry: Arc<Entry<V>>) {
        if self.entries.len() >= self.sweep_at {
            self.entries.retain(|_, e| !e.is_removed());
            self.sweep_at = (self.entries.len() * 2).max(MIN_SWEEP);
        }
        self.entries.insert(key, entry);
    }
}

/// One globally consistent map whose reads take no lock.
///
/// Writes ([`insert`](Self::insert), [`remove`](Self::remove),
/// [`retain`](Self::retain)) lock one of a set of padded stripes — keep them
/// off the request path (a login, an eviction sweep). Reads
/// ([`with`](Self::with), [`get_cloned`](Self::get_cloned)) are answered from
/// this shard's own index of entries it has seen: a hash lookup and one
/// atomic load, no lock, no write to memory another core reads. A key this
/// shard has not seen yet costs one stripe lock, once.
///
/// A removal is visible everywhere as soon as `remove` returns: the old entry
/// is marked removed, and a shard holding it re-reads.
///
/// ```
/// use rt_core::state::SharedMap;
///
/// let sessions: SharedMap<String, u64> = SharedMap::new();
/// sessions.insert("sid-1".to_string(), 42);
/// assert_eq!(sessions.get_cloned("sid-1"), Some(42));
///
/// std::thread::scope(|s| {
///     s.spawn(|| assert_eq!(sessions.with("sid-1", |uid| *uid), Some(42)));
/// });
///
/// sessions.remove("sid-1");
/// assert_eq!(sessions.get_cloned("sid-1"), None);
/// ```
pub struct SharedMap<K: 'static, V: 'static> {
    hasher: RandomState,
    stripes: Box<[Stripe<K, V>]>,
    index: PerShard<RefCell<Index<K, V>>>,
}

impl<K, V> SharedMap<K, V>
where
    K: Hash + Eq + Clone + Send + 'static,
    V: Send + Sync + 'static,
{
    /// An empty map with a stripe count sized to this machine (`4 ×` its
    /// parallelism, rounded up to a power of two).
    pub fn new() -> Self {
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        Self::with_stripes(cores * 4)
    }

    /// An empty map with at least `stripes` stripes (rounded up to a power of
    /// two).
    pub fn with_stripes(stripes: usize) -> Self {
        let n = stripes.max(1).next_power_of_two();
        Self {
            hasher: RandomState::new(),
            stripes: (0..n).map(|_| Padded(Mutex::new(HashMap::new()))).collect(),
            index: PerShard::new(|| RefCell::new(Index::new())),
        }
    }

    fn stripe<Q: Hash + ?Sized>(&self, key: &Q) -> &Mutex<HashMap<K, Arc<Entry<V>>>> {
        let h = self.hasher.hash_one(key) as usize;
        &self.stripes[h & (self.stripes.len() - 1)].0
    }

    /// Run `f` on the value for `key`, if present. No lock when this shard has
    /// read the key before.
    ///
    /// `f` runs while this shard's index is borrowed; it may read this map
    /// again, but a key read for the first time inside `f` is not remembered.
    pub fn with<Q, R>(&self, key: &Q, f: impl FnOnce(&V) -> R) -> Option<R>
    where
        K: std::borrow::Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let index = self.index.get();
        {
            let view = index.borrow();
            if let Some(entry) = view.entries.get(key) {
                if !entry.is_removed() {
                    return Some(f(&entry.value));
                }
            }
        }
        self.with_slow(&index, key, f)
    }

    #[cold]
    fn with_slow<Q, R>(
        &self,
        index: &RefCell<Index<K, V>>,
        key: &Q,
        f: impl FnOnce(&V) -> R,
    ) -> Option<R>
    where
        K: std::borrow::Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let found = {
            let stripe = lock(self.stripe(key));
            stripe
                .get_key_value(key)
                .map(|(k, e)| (k.clone(), Arc::clone(e)))
        };
        match found {
            Some((k, entry)) => {
                let r = f(&entry.value);
                if let Ok(mut view) = index.try_borrow_mut() {
                    view.remember(k, entry);
                }
                Some(r)
            }
            None => {
                if let Ok(mut view) = index.try_borrow_mut() {
                    view.entries.remove(key);
                }
                None
            }
        }
    }

    /// A clone of the value for `key`, if present.
    pub fn get_cloned<Q>(&self, key: &Q) -> Option<V>
    where
        K: std::borrow::Borrow<Q>,
        Q: Hash + Eq + ?Sized,
        V: Clone,
    {
        self.with(key, V::clone)
    }

    /// Whether `key` is present.
    pub fn contains_key<Q>(&self, key: &Q) -> bool
    where
        K: std::borrow::Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.with(key, |_| ()).is_some()
    }

    /// Run `f` on the value for `key`, inserting `make()` first if absent.
    /// The insert, when it happens, takes the key's stripe lock; concurrent
    /// callers for the same absent key agree on one value.
    pub fn with_or_insert<R>(
        &self,
        key: K,
        make: impl FnOnce() -> V,
        f: impl FnOnce(&V) -> R,
    ) -> R {
        let mut make = Some(make);
        let mut f = Some(f);
        if let Some(r) = self.with(&key, |v| (f.take().expect("f runs once"))(v)) {
            return r;
        }
        self.with_or_insert_locked(
            key,
            make.take().expect("make runs once"),
            f.take().expect("f runs once"),
        )
    }

    /// [`with_or_insert`](Self::with_or_insert) that always consults the key's
    /// stripe, skipping this shard's index — for a writer whose cached entry
    /// told it the entry was retired (see [`retain`](Self::retain)) and that
    /// must see what replaced it.
    pub fn with_or_insert_locked<R>(
        &self,
        key: K,
        make: impl FnOnce() -> V,
        f: impl FnOnce(&V) -> R,
    ) -> R {
        let mut make = Some(make);
        let mut f = Some(f);
        let entry = {
            let mut stripe = lock(self.stripe(&key));
            Arc::clone(stripe.entry(key.clone()).or_insert_with(|| {
                Arc::new(Entry {
                    value: (make.take().expect("make runs once"))(),
                    removed: AtomicBool::new(false),
                })
            }))
        };
        let r = (f.take().expect("f runs once"))(&entry.value);
        if let Ok(mut view) = self.index.get().try_borrow_mut() {
            view.remember(key, entry);
        }
        r
    }

    /// Insert `value` under `key`, replacing (and marking removed) any
    /// previous entry. Returns whether a previous entry existed.
    pub fn insert(&self, key: K, value: V) -> bool {
        let entry = Arc::new(Entry {
            value,
            removed: AtomicBool::new(false),
        });
        let old = lock(self.stripe(&key)).insert(key, entry);
        match old {
            Some(old) => {
                old.mark_removed();
                true
            }
            None => false,
        }
    }

    /// Insert `value` under `key` unless an entry exists that `keep` says to
    /// keep (e.g. one that has not expired). The check and the insert happen
    /// under the key's stripe lock. Returns `None` when the existing entry was
    /// kept, else `Some(replaced)` — whether an entry was replaced.
    pub fn insert_unless(&self, key: K, value: V, keep: impl FnOnce(&V) -> bool) -> Option<bool> {
        let mut stripe = lock(self.stripe(&key));
        if stripe.get(&key).is_some_and(|e| keep(&e.value)) {
            return None;
        }
        let entry = Arc::new(Entry { value, removed: AtomicBool::new(false) });
        let old = stripe.insert(key, entry);
        let replaced = old.is_some();
        if let Some(old) = old {
            old.mark_removed();
        }
        Some(replaced)
    }

    /// Remove `key` only if its current value satisfies `pred` (e.g. it has
    /// expired) — so a value someone else just replaced is left alone.
    /// Returns whether it removed.
    pub fn remove_if<Q>(&self, key: &Q, pred: impl FnOnce(&V) -> bool) -> bool
    where
        K: std::borrow::Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let mut stripe = lock(self.stripe(key));
        if !stripe.get(key).is_some_and(|e| pred(&e.value)) {
            return false;
        }
        if let Some(old) = stripe.remove(key) {
            old.mark_removed();
        }
        true
    }

    /// Remove `key`. Every shard stops seeing it once this returns. Returns
    /// whether it was present.
    pub fn remove<Q>(&self, key: &Q) -> bool
    where
        K: std::borrow::Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let old = lock(self.stripe(key)).remove(key);
        match old {
            Some(old) => {
                old.mark_removed();
                true
            }
            None => false,
        }
    }

    /// Keep only the entries for which `keep` returns true, one stripe at a
    /// time (for TTL sweeps and idle eviction). Returns how many were removed.
    ///
    /// A writer may be updating a value in place (through its own lock or
    /// atomics) while `keep` judges it. To never lose such a write, retire the
    /// value inside `keep` under that same lock (a `dead` flag, a sentinel)
    /// and have the writer, on finding it retired, retry through
    /// [`with_or_insert_locked`](Self::with_or_insert_locked).
    pub fn retain(&self, mut keep: impl FnMut(&K, &V) -> bool) -> usize {
        let mut removed = 0;
        for stripe in self.stripes.iter() {
            lock(&stripe.0).retain(|k, e| {
                let kept = keep(k, &e.value);
                if !kept {
                    e.mark_removed();
                    removed += 1;
                }
                kept
            });
        }
        removed
    }

    /// Visit every entry, one stripe at a time (not for the request path).
    pub fn for_each(&self, mut f: impl FnMut(&K, &V)) {
        for stripe in self.stripes.iter() {
            for (k, e) in lock(&stripe.0).iter() {
                f(k, &e.value);
            }
        }
    }

    /// Remove every entry.
    pub fn clear(&self) {
        self.retain(|_, _| false);
    }

    /// The number of entries (locks every stripe in turn — not for the
    /// request path).
    pub fn len(&self) -> usize {
        self.stripes.iter().map(|s| lock(&s.0).len()).sum()
    }

    /// Whether the map is empty (locks every stripe in turn).
    pub fn is_empty(&self) -> bool {
        self.stripes.iter().all(|s| lock(&s.0).is_empty())
    }
}

impl<K, V> Default for SharedMap<K, V>
where
    K: Hash + Eq + Clone + Send + 'static,
    V: Send + Sync + 'static,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<K: 'static, V: 'static> fmt::Debug for SharedMap<K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedMap")
            .field("stripes", &self.stripes.len())
            .finish_non_exhaustive()
    }
}

// ---------------------------------------------------------------------------
// Counter
// ---------------------------------------------------------------------------

static NEXT_COUNTER_SLOT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

thread_local! {
    /// This thread's slot in every [`Counter`], assigned on first use.
    static COUNTER_SLOT: std::cell::Cell<usize> = const { std::cell::Cell::new(usize::MAX) };
}

fn counter_slot() -> usize {
    COUNTER_SLOT
        .try_with(|slot| {
            if slot.get() == usize::MAX {
                slot.set(NEXT_COUNTER_SLOT.fetch_add(1, Ordering::Relaxed));
            }
            slot.get()
        })
        .unwrap_or(0)
}

/// A counter many shards add to at once, summed only when read — hit/miss
/// counts, request totals.
///
/// Each thread adds to its own padded slot (threads beyond the slot count
/// share, still correctly — every add is atomic), so an increment never pulls
/// a cache line another core is writing. [`sum`](Self::sum) adds the slots up.
///
/// ```
/// use rt_core::state::Counter;
///
/// let hits = Counter::new();
/// std::thread::scope(|s| {
///     for _ in 0..4 {
///         s.spawn(|| (0..1000).for_each(|_| hits.add(1)));
///     }
/// });
/// assert_eq!(hits.sum(), 4000);
/// ```
pub struct Counter {
    slots: Box<[Padded<AtomicU64>]>,
}

impl Counter {
    /// A zeroed counter with a slot per core (rounded up to a power of two).
    pub fn new() -> Self {
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        Self { slots: (0..cores.next_power_of_two()).map(|_| Padded(AtomicU64::new(0))).collect() }
    }

    /// Add `n`.
    #[inline]
    pub fn add(&self, n: u64) {
        let i = counter_slot() & (self.slots.len() - 1);
        self.slots[i].0.fetch_add(n, Ordering::Relaxed);
    }

    /// The total so far.
    pub fn sum(&self) -> u64 {
        self.slots.iter().map(|s| s.0.load(Ordering::Relaxed)).fold(0, u64::wrapping_add)
    }

    /// Reset to zero (not atomic with concurrent adds).
    pub fn reset(&self) {
        for slot in self.slots.iter() {
            slot.0.store(0, Ordering::Relaxed);
        }
    }
}

impl Default for Counter {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for Counter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Counter").field("sum", &self.sum()).finish()
    }
}

// ---------------------------------------------------------------------------
// Snapshot
// ---------------------------------------------------------------------------

/// One value that rarely changes, read by every shard for the cost of one
/// atomic load.
///
/// Each shard keeps the `Arc<T>` it last read and the version it came with;
/// [`with`](Self::with) compares that version with the shared one — a cache
/// line that stays in every core's cache while nobody writes it — and only
/// takes the lock when the value has moved. Writers ([`set`](Self::set),
/// [`update`](Self::update)) serialise on the lock.
///
/// ```
/// use rt_core::state::Snapshot;
///
/// let banned: Snapshot<Vec<&str>> = Snapshot::new(vec!["10.0.0.9"]);
/// assert!(banned.with(|list| list.contains(&"10.0.0.9")));
/// banned.update(|list| list.iter().copied().chain(["10.0.0.7"]).collect());
/// assert_eq!(banned.with(Vec::len), 2);
/// ```
pub struct Snapshot<T: 'static> {
    version: Padded<AtomicU64>,
    value: Padded<Mutex<Arc<T>>>,
    cache: PerShard<RefCell<(u64, Option<Arc<T>>)>>,
}

impl<T: Send + Sync + 'static> Snapshot<T> {
    /// A snapshot holding `value`.
    pub fn new(value: T) -> Self {
        Self {
            version: Padded(AtomicU64::new(1)),
            value: Padded(Mutex::new(Arc::new(value))),
            cache: PerShard::new(|| RefCell::new((0, None))),
        }
    }

    /// Run `f` on the current value.
    ///
    /// `f` runs while this shard's cached copy is borrowed; it may call `with`
    /// on this snapshot again.
    pub fn with<R>(&self, f: impl FnOnce(&T) -> R) -> R {
        let version = self.version.0.load(Ordering::Acquire);
        let cache = self.cache.get();
        {
            let cached = cache.borrow();
            if cached.0 == version {
                if let Some(value) = &cached.1 {
                    return f(value);
                }
            }
        }
        // Read after the version: the value is at least that new.
        let current = Arc::clone(&lock(&self.value.0));
        let r = f(&current);
        if let Ok(mut cached) = cache.try_borrow_mut() {
            *cached = (version, Some(current));
        }
        r
    }

    /// A shared handle to the current value (one atomic increment — prefer
    /// [`with`](Self::with) on the request path).
    pub fn load(&self) -> Arc<T> {
        Arc::clone(&lock(&self.value.0))
    }

    /// Replace the value.
    pub fn set(&self, value: T) {
        let mut slot = lock(&self.value.0);
        *slot = Arc::new(value);
        self.version.0.fetch_add(1, Ordering::Release);
    }

    /// Replace the value with `f(current)`, atomically with respect to other
    /// writers.
    pub fn update(&self, f: impl FnOnce(&T) -> T) {
        let mut slot = lock(&self.value.0);
        let next = f(&slot);
        *slot = Arc::new(next);
        self.version.0.fetch_add(1, Ordering::Release);
    }
}

impl<T: 'static> fmt::Debug for Snapshot<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Snapshot")
            .field("version", &self.version.0.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::sync::Barrier;

    #[test]
    fn per_shard_values_are_per_thread() {
        let n: PerShard<Cell<u32>> = PerShard::new(|| Cell::new(0));
        n.get().set(5);
        assert_eq!(n.get().get(), 5);
        std::thread::scope(|s| {
            s.spawn(|| {
                assert_eq!(n.get().get(), 0);
                n.get().set(9);
                assert_eq!(n.get().get(), 9);
            });
        });
        assert_eq!(n.get().get(), 5);
    }

    #[test]
    fn a_reused_slot_does_not_leak_the_old_value() {
        let first: PerShard<Cell<u32>> = PerShard::new(|| Cell::new(1));
        first.get().set(77);
        drop(first);
        // Likely reuses the freed id; must start from its own factory.
        let second: PerShard<Cell<u32>> = PerShard::new(|| Cell::new(1));
        assert_eq!(second.get().get(), 1);
    }

    #[test]
    fn a_factory_may_use_another_per_shard() {
        let inner: PerShard<u32> = PerShard::new(|| 3);
        let inner = Arc::new(inner);
        let inner2 = Arc::clone(&inner);
        let outer: PerShard<u32> = PerShard::new(move || *inner2.get() * 2);
        assert_eq!(*outer.get(), 6);
    }

    #[test]
    fn shared_map_reads_see_writes_from_other_threads() {
        let m: SharedMap<u32, String> = SharedMap::with_stripes(4);
        m.insert(1, "a".into());
        assert_eq!(m.get_cloned(&1).as_deref(), Some("a"));
        std::thread::scope(|s| {
            s.spawn(|| {
                assert_eq!(m.get_cloned(&1).as_deref(), Some("a"));
                m.insert(1, "b".into());
            });
        });
        // This thread had "a" in its index; the replace marked it removed.
        assert_eq!(m.get_cloned(&1).as_deref(), Some("b"));
        std::thread::scope(|s| {
            s.spawn(|| assert!(m.remove(&1)));
        });
        assert_eq!(m.get_cloned(&1), None);
        assert!(!m.contains_key(&1));
    }

    #[test]
    fn with_or_insert_agrees_on_one_value_across_threads() {
        let m: SharedMap<u32, AtomicU64> = SharedMap::new();
        let threads = 8;
        let bar = Barrier::new(threads);
        std::thread::scope(|s| {
            for _ in 0..threads {
                s.spawn(|| {
                    bar.wait();
                    for _ in 0..1000 {
                        m.with_or_insert(
                            7,
                            || AtomicU64::new(0),
                            |n| n.fetch_add(1, Ordering::Relaxed),
                        );
                    }
                });
            }
        });
        assert_eq!(m.with(&7, |n| n.load(Ordering::Relaxed)), Some(8000));
    }

    #[test]
    fn insert_unless_and_remove_if_are_conditional() {
        let m: SharedMap<u32, u32> = SharedMap::new();
        assert_eq!(m.insert_unless(1, 10, |_| true), Some(false), "absent: inserted");
        assert_eq!(m.insert_unless(1, 11, |old| *old == 10), None, "kept the existing value");
        assert_eq!(m.insert_unless(1, 12, |old| *old == 99), Some(true), "replaced a value not worth keeping");
        assert_eq!(m.get_cloned(&1), Some(12));
        assert!(!m.remove_if(&1, |v| *v == 10), "predicate false: left alone");
        assert!(m.remove_if(&1, |v| *v == 12));
        assert_eq!(m.get_cloned(&1), None);
    }

    #[test]
    fn for_each_visits_every_entry() {
        let m: SharedMap<u32, u32> = SharedMap::with_stripes(4);
        for k in 0..20 {
            m.insert(k, k * 2);
        }
        let mut sum = 0;
        m.for_each(|_, v| sum += v);
        assert_eq!(sum, (0..20).map(|k| k * 2).sum::<u32>());
    }

    #[test]
    fn a_retired_entry_is_replaced_through_the_locked_path() {
        use std::sync::atomic::AtomicU64;
        const DEAD: u64 = u64::MAX;
        let m: SharedMap<u32, AtomicU64> = SharedMap::new();
        m.with_or_insert(1, || AtomicU64::new(5), |_| ());
        // A sweep retires the value under its own atomic, then removes it.
        m.retain(|_, v| v.compare_exchange(5, DEAD, Ordering::SeqCst, Ordering::SeqCst).is_err());
        // A writer holding the old entry sees DEAD and retries on the stripe.
        let wrote = m.with(&1, |v| v.load(Ordering::SeqCst) != DEAD && v.compare_exchange(5, 9, Ordering::SeqCst, Ordering::SeqCst).is_ok());
        assert_ne!(wrote, Some(true));
        m.with_or_insert_locked(1, || AtomicU64::new(9), |_| ());
        assert_eq!(m.with(&1, |v| v.load(Ordering::SeqCst)), Some(9));
    }

    #[test]
    fn retain_removes_and_hides_entries_everywhere() {
        let m: SharedMap<u32, u32> = SharedMap::with_stripes(2);
        for k in 0..10 {
            m.insert(k, k);
        }
        for k in 0..10 {
            assert_eq!(m.get_cloned(&k), Some(k));
        }
        assert_eq!(m.retain(|_, v| v % 2 == 0), 5);
        assert_eq!(m.len(), 5);
        for k in 0..10 {
            assert_eq!(m.get_cloned(&k), (k % 2 == 0).then_some(k));
        }
        m.clear();
        assert!(m.is_empty());
    }

    #[test]
    fn the_index_sweeps_removed_entries() {
        let m: SharedMap<u32, u32> = SharedMap::with_stripes(1);
        for k in 0..1000 {
            m.insert(k, k);
            assert_eq!(m.get_cloned(&k), Some(k));
            m.remove(&k);
        }
        let view = m.index.get();
        assert!(
            view.borrow().entries.len() <= 2 * MIN_SWEEP,
            "index kept {}",
            view.borrow().entries.len()
        );
    }

    #[test]
    fn reading_the_map_inside_with_does_not_panic() {
        let m: SharedMap<u32, u32> = SharedMap::new();
        m.insert(1, 10);
        m.insert(2, 20);
        // Key 2 is first read inside `with` on key 1: served, not remembered.
        let sum = m.with(&1, |a| a + m.with(&2, |b| *b).unwrap());
        assert_eq!(sum, Some(30));
        assert_eq!(m.get_cloned(&2), Some(20));
    }

    #[test]
    fn snapshot_readers_see_updates_from_other_threads() {
        let s: Snapshot<u32> = Snapshot::new(1);
        assert_eq!(s.with(|v| *v), 1);
        std::thread::scope(|sc| {
            sc.spawn(|| {
                assert_eq!(s.with(|v| *v), 1);
                s.set(2);
            });
        });
        assert_eq!(s.with(|v| *v), 2);
        s.update(|v| v + 1);
        assert_eq!(s.with(|v| *v), 3);
        assert_eq!(*s.load(), 3);
        assert_eq!(s.with(|a| a + s.with(|b| *b)), 6);
    }
}
