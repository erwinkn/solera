//! What a re-keyed batch does (docs/per-key-processing.md §17), decided from
//! keys alone: no value crosses into it, and it runs nothing.
//!
//! The partition holds one version of each input key, and every output key
//! it stores was computed from exactly those versions of its inputs. A batch
//! keeps it so. Its keys are the changed (`C`) and deleted (`D`) keys it was
//! planned with, and the inputs it pulls in:
//!
//! 1. **Round 1.** Each key of `C` is called alone ([`Resolver::first`]).
//!    What it returns are its claims: the output keys it produced, per
//!    output (an output it did not return is not changed by it).
//! 2. **Touched.** An output key is touched when a key of `C` claims it now,
//!    or a batch key claimed it before and changes it: deleted, failing, or
//!    returning its output.
//! 3. **Groups.** The batch keys of one touched output key, claiming it now
//!    or before, are one group ([`Groups`]): a group commits whole or not at
//!    all.
//! 4. **Pulled in.** A touched key's inputs outside the batch are the links
//!    read backwards ([`Resolver::asked`], [`Resolver::answer`]). One that
//!    upstream holds at another version than the partition does (owed)
//!    joins the batch, called alone in turn ([`Resolver::pending`]); and so
//!    on until no owed input is reached. Every other input outside the batch
//!    is read at upstream's head, which is the version the partition holds.
//!    A key whose failure names a batch key as its cause is brought along the
//!    same way ([`Resolver::bring`]): the batch's commit changes its cause's
//!    record, and a record never outlives or contradicts its cause's.
//! 5. **Round 2** ([`Resolver::plan`]): a touched key with no input is
//!    removed; with one, which returned it in round 1, that call's rows are
//!    taken; otherwise one more call given exactly its inputs computes it
//!    ([`Call`]), keys with the same inputs sharing it. A parameter that
//!    takes one value cannot be given several inputs: their keys fail.
//!
//! **A group in which anything does not succeed changes nothing**
//! ([`Resolver::decide`]): a call that fails, is interrupted or is held, a
//! conflict, or a store refusing one of its output keys. Each of its keys
//! keeps its links and what it fed, and its outcome names the cause: its
//! own failure, or the one it is computed with ([`Why::Blocked`]). So a
//! failure going moot (KEY-3) meets the outputs as they were, and a key
//! retried meets every input it is computed with.
//!
//! The links change only for the keys of a group that commits
//! ([`Decision::links`]): a deleted key's entry goes; a called key's becomes
//! its claims.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock};

use super::{Claimants, Lists};
use crate::codec::Enc;
use crate::progress::Key as Owned;

/// A key as the resolver holds it: allocated once per batch, every map that
/// names it sharing it.
pub type Key = Arc<[u8]>;

/// Per output name, output keys.
pub type Keys = BTreeMap<Key, BTreeSet<Key>>;

fn shared(k: &[u8]) -> Key {
    Key::from(k)
}

/// What a call returned: per output it returned, the keys it holds rows for,
/// sorted and distinct (as [`returned`] makes them). An output it did not
/// return (or returned as None) is not in it: no change.
pub type Returned = Vec<(Key, Vec<Key>)>;

/// `Returned` from any pairs: by output name, each list sorted and distinct.
pub fn returned(by: impl IntoIterator<Item = (Key, Vec<Key>)>) -> Returned {
    let mut found: Returned = by.into_iter().collect();
    found.sort_by(|a, b| a.0.cmp(&b.0)); // stable: an output named twice keeps its order
    found.dedup_by(|b, a| {
        let same = a.0 == b.0;
        if same {
            a.1.append(&mut b.1);
        }
        same
    });
    for (_, keys) in &mut found {
        keys.sort_unstable();
        keys.dedup();
    }
    found
}

fn of<'a>(by: &'a Returned, output: &[u8]) -> Option<&'a Vec<Key>> {
    by.binary_search_by(|(n, _)| (**n).cmp(output))
        .ok()
        .map(|i| &by[i].1)
}

/// A batch key's links as the resolver holds them: per output, sorted.
type Stored = Vec<(Key, Vec<Key>)>;

fn stored_of(lists: &Lists) -> Stored {
    lists
        .iter()
        .map(|(o, ks)| (shared(o), ks.iter().map(|k| shared(k)).collect()))
        .collect()
}

/// How a call ended.
#[derive(Clone, Debug, PartialEq)]
pub enum Ran {
    Ok(Returned),
    Failed,
    Interrupted,
    /// An input it needs could not be loaded at a version the batch can
    /// trust (`batch.hold`). Not run.
    Held,
}

/// What the engine says of an input key outside the batch that a touched
/// key reads.
#[derive(Clone, Debug, PartialEq)]
pub enum Outside {
    /// The partition holds the version upstream has at the batch's head: it
    /// is read there, and stays outside.
    Current,
    /// Owed, and upstream holds it: it joins the batch, to be called alone.
    /// Its links as stored.
    Changed(Lists),
    /// Owed, and upstream deleted it: it joins the batch as a deletion.
    Deleted(Lists),
}

/// A round-2 call: its inputs, sorted, and the output keys it is for.
#[derive(Clone, Debug, PartialEq)]
pub struct Call {
    pub inputs: Vec<Key>,
    /// (output, key), sorted.
    pub wants: Vec<(Key, Key)>,
}

/// Where an output key's rows come from.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Source {
    /// The round-1 call of this input key.
    First(Key),
    /// This round-2 call.
    Second(usize),
}

/// Why a batch key did not succeed.
#[derive(Clone, Debug, PartialEq)]
pub enum Why {
    /// Its round-1 call raised.
    Call,
    /// A parameter that takes one value: `key` of `output` is produced by
    /// all of `inputs`.
    Conflict {
        output: Key,
        key: Key,
        inputs: Vec<Key>,
    },
    /// Round-2 call `call`, computing `key` of `output` in this key's group,
    /// raised.
    Computing { output: Key, key: Key, call: usize },
    /// Batch key `by` of its group failed for its own reason; `key` of
    /// `output` is what joins this key to the group.
    Blocked { output: Key, key: Key, by: Key },
    /// The store refused `key` of `output`, in this key's group.
    Refused { output: Key, key: Key },
}

/// How a batch key ends.
#[derive(Clone, Debug, PartialEq)]
pub enum Outcome {
    Ok,
    /// Deleted upstream; what it fed is settled.
    Removed,
    Failed(Why),
    /// A cancel stopped a call of its group. Stays owed.
    Interrupted,
    /// An input of its group was held back at load. Stays owed, with no
    /// outcome.
    Held,
}

impl Outcome {
    fn rank(&self) -> u8 {
        match self {
            Outcome::Ok | Outcome::Removed => 0,
            Outcome::Held => 1,
            Outcome::Interrupted => 2,
            Outcome::Failed(_) => 3,
        }
    }
}

fn rank_of(r: &Ran) -> u8 {
    match r {
        Ran::Ok(_) => 0,
        Ran::Held => 1,
        Ran::Interrupted => 2,
        Ran::Failed => 3,
    }
}

/// What the batch does.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Decision {
    /// Per output, each key written and where its rows come from.
    pub writes: BTreeMap<Key, BTreeMap<Key, Source>>,
    /// Per output, the keys removed.
    pub removes: Keys,
    /// Each batch key's outcome, pulled keys included.
    pub outcomes: BTreeMap<Key, Outcome>,
    /// The links' entries that change: each input key's new lists, empty for
    /// an entry that goes, as [`super::encode_delta`] writes them.
    pub links: Vec<u8>,
    /// Per output, the keys written or removed that share a group with
    /// another key of that output, each with its group's number: a store
    /// writes a group whole or not at all.
    pub groups: BTreeMap<Key, BTreeMap<Key, u32>>,
    /// Each key of a group that does not commit whose record is not its own
    /// failure (blocked, canceled, a conflict), but the group's
    /// cause: the group's cause, a key of it that keeps a record, which the
    /// others' records name. The key whose own outcome is the group's, or
    /// else its least key that is not unchanged. A batch that meets any of
    /// them brings the others along.
    pub by: BTreeMap<Key, Key>,
}

/// What a touched key becomes, before round 2.
#[derive(Clone, Debug, PartialEq)]
enum Fate {
    Remove,
    Take(Key),
    /// Several inputs to a parameter that takes one.
    Conflict(Vec<Key>),
    Called(usize),
}

/// A batch key (`member`, its place in [`Index::keys`]) naming an output
/// key: claiming it now (its round-1 call returns it) or before (its stored
/// links name it), and whether it changes it.
struct Slot {
    o: Key,
    x: Key,
    before: bool,
    member: u32,
    changes: bool,
}

/// A touched key's fate, and its group (by root) as `Resolver::joined`
/// holds it when [`Resolver::plan`] decided it.
struct Fated {
    o: Key,
    x: Key,
    root: usize,
    fate: Fate,
}

/// One output key, as the batch's keys name it: a run of the index.
struct Entry<'a> {
    keys: &'a [Key],
    o: &'a Key,
    x: &'a Key,
    /// The keys of `C` whose round-1 call returns it.
    now: &'a [Slot],
    /// The batch keys whose stored links name it.
    before: &'a [Slot],
    /// Whether a batch key changes it.
    touched: bool,
}

impl<'a> Entry<'a> {
    fn of(keys: &'a [Key], run: &'a [Slot]) -> Entry<'a> {
        let split = run.partition_point(|s| !s.before);
        let (now, before) = run.split_at(split);
        Entry {
            keys,
            o: &run[0].o,
            x: &run[0].x,
            now,
            before,
            touched: !now.is_empty() || before.iter().any(|s| s.changes),
        }
    }

    /// A key that names it (its place): for a touched key, any of its group.
    fn member(&self) -> usize {
        self.now
            .first()
            .or(self.before.first())
            .expect("an entry has a member")
            .member as usize
    }

    /// Whether batch key `place` names it.
    fn names(&self, place: usize) -> bool {
        self.now
            .iter()
            .chain(self.before)
            .any(|s| s.member as usize == place)
    }

    /// Whether `k`'s call returns it.
    fn claimed_now(&self, k: &Key) -> bool {
        self.now.iter().any(|s| self.keys[s.member as usize] == *k)
    }
}

/// Every output key the batch's keys name: the batch's keys, sorted (a
/// key's place), and one list of slots, sorted by output, key, claims now
/// before claims before, then place.
struct Index {
    keys: Vec<Key>,
    slots: Vec<Slot>,
}

impl Index {
    fn place(&self, k: &[u8]) -> usize {
        self.keys
            .binary_search_by(|x| (**x).cmp(k))
            .expect("a batch key")
    }

    fn entries(&self) -> impl Iterator<Item = Entry<'_>> {
        self.slots
            .chunk_by(|a, b| a.o == b.o && a.x == b.x)
            .map(|run| Entry::of(&self.keys, run))
    }

    fn get(&self, o: &[u8], x: &[u8]) -> Option<Entry<'_>> {
        let lo = self.slots.partition_point(|s| (&*s.o, &*s.x) < (o, x));
        let n = self.slots[lo..].partition_point(|s| (&*s.o, &*s.x) == (o, x));
        (n > 0).then(|| Entry::of(&self.keys, &self.slots[lo..lo + n]))
    }
}

/// The batch's keys joined through the touched keys they share: a union-find
/// over their places.
struct Groups {
    parent: Vec<u32>,
}

impl Groups {
    fn root(&self, mut i: usize) -> usize {
        while self.parent[i] as usize != i {
            i = self.parent[i] as usize;
        }
        i
    }

    /// Batch key `k`'s group.
    fn of(&self, ix: &Index, k: &[u8]) -> usize {
        self.root(ix.place(k))
    }

    fn join(&mut self, a: usize, b: usize) {
        let (mut a, mut b) = (a, b);
        // Halve the paths as they are walked: one pass stays near linear.
        while self.parent[a] as usize != a {
            let up = self.parent[self.parent[a] as usize];
            self.parent[a] = up;
            a = up as usize;
        }
        while self.parent[b] as usize != b {
            let up = self.parent[self.parent[b] as usize];
            self.parent[b] = up;
            b = up as usize;
        }
        if a != b {
            // The smaller place is the root: a group's number is stable.
            let (lo, hi) = (a.min(b), a.max(b));
            self.parent[hi] = lo as u32;
        }
    }
}

/// Why a group does not commit.
#[derive(Clone, Debug)]
enum Cause {
    /// A batch key's own outcome.
    Key(Key),
    /// A round-2 call computing `key` of `output`.
    Computing(Key, Key, usize),
    /// The store refused `key` of `output`.
    Refused(Key, Key),
    /// Fate `fates[i]`, a parameter that takes one value given several
    /// inputs, none of them a batch key: its group fails for it.
    Conflict(usize),
}

pub struct Resolver {
    several: bool,
    changed: BTreeSet<Key>,
    deleted: BTreeSet<Key>,
    /// The keys pulled in, of `changed` and `deleted`.
    pulled: BTreeSet<Key>,
    /// The batch keys' links as stored, of those that have any.
    stored: BTreeMap<Key, Stored>,
    first: BTreeMap<Key, Ran>,
    /// (output, key) -> its claimants as stored, for the keys answered that
    /// have any.
    claimants: BTreeMap<(Key, Key), Vec<Key>>,
    /// The (output, key) pairs answered, sorted: most have no claimant.
    answered: Vec<(Key, Key)>,
    /// The keys last asked about, answered by [`Resolver::answer`].
    asking: Vec<(Key, Key)>,
    /// Those of them no batch key's stored links name: the engine finds
    /// their one input, if they have one, where the inverse holds none.
    unnamed: Vec<(Key, Key)>,
    /// Whether a key may be left to ask: not once every key asked is
    /// answered, until the batch's keys or calls change.
    to_ask: bool,
    /// Input keys outside the batch to bring along, not asked about yet:
    /// their failures name one of its keys as their cause, whose record the
    /// batch's commit changes.
    bring: Vec<Key>,
    /// Input keys outside the batch a read found absent, not asked about
    /// yet: the engine pulls each in as a deletion.
    absent: Vec<Key>,
    /// Inputs outside the batch, read at upstream's head.
    current: BTreeSet<Key>,
    /// What each touched key of a group with no failure becomes, sorted.
    fates: Vec<Fated>,
    calls: Vec<Call>,
    second: Vec<Ran>,
    /// The output keys the batch's keys name, and their groups: built once
    /// for the keys and calls so far, again when they change.
    joined: OnceLock<(Index, Groups)>,
    /// Batch keys taken as they are (by `all` or a key list): they keep no
    /// record, so none is a group's cause.
    unchanged: BTreeSet<Key>,
    /// Keys a read found absent that the batch does not owe a change: outside
    /// it, or taken as they are (`unchanged`). Taken in as deletions for the
    /// batch alone, since upstream still lists them; one whose group does not
    /// commit stays as it was (held), with no record of its own.
    missed: BTreeSet<Key>,
}

impl Resolver {
    /// `several`: a call may be given several input keys (a `dict[str, T]`
    /// parameter). `changed` and `deleted`: the planned keys, disjoint.
    /// `stored`: the links of those that have any.
    pub fn new(
        several: bool,
        changed: BTreeSet<Key>,
        deleted: BTreeSet<Key>,
        stored: BTreeMap<Owned, Lists>,
    ) -> Resolver {
        Resolver {
            several,
            changed,
            deleted,
            pulled: BTreeSet::new(),
            stored: stored
                .iter()
                .map(|(k, l)| (shared(k), stored_of(l)))
                .collect(),
            first: BTreeMap::new(),
            claimants: BTreeMap::new(),
            answered: vec![],
            asking: vec![],
            unnamed: vec![],
            to_ask: true,
            bring: vec![],
            absent: vec![],
            current: BTreeSet::new(),
            fates: vec![],
            joined: OnceLock::new(),
            calls: vec![],
            second: vec![],
            unchanged: BTreeSet::new(),
            missed: BTreeSet::new(),
        }
    }

    /// The batch keys taken as they are, unchanged upstream: a key list or
    /// `all` processes them, and they keep no record.
    pub fn unchanged(&mut self, keys: impl IntoIterator<Item = Key>) {
        self.unchanged.extend(keys);
    }

    /// Input keys outside the batch whose failures name one of its keys as
    /// their cause: the engine is asked about them with the next keys asked
    /// ([`Resolver::brought`]), and an owed one joins the batch.
    pub fn bring(&mut self, keys: impl IntoIterator<Item = Key>) {
        let new: Vec<Key> = keys.into_iter().filter(|k| !self.in_batch(k)).collect();
        self.bring.extend(new);
        self.bring.sort_unstable();
        self.bring.dedup();
    }

    /// The keys to bring along that the engine is to be asked about now,
    /// sorted: once each.
    pub fn brought(&mut self) -> Vec<Key> {
        std::mem::take(&mut self.bring)
    }

    /// Keys read outside the plan (pulled in, or read by round 2) that the
    /// load found absent though upstream lists them: the batch takes each in
    /// as a deletion for itself, as a key of the plan served absent is. One
    /// pulled in already turns into a deletion at once; another is asked of
    /// the engine with the next keys asked ([`Resolver::found_absent`]),
    /// which pulls it in as one, with its stored links. A planned key taken
    /// as it is and served absent at load comes as a deletion already: named
    /// here, it keeps no record if its group does not commit.
    pub fn absent(&mut self, keys: impl IntoIterator<Item = Key>) {
        for k in keys {
            if self.changed.remove(&k) {
                self.first.remove(&k);
                self.deleted.insert(k);
            } else if self.deleted.contains(&k) {
                // Planned as it is (`all`, a key list), served absent at load.
                self.missed.insert(k);
            } else if !self.in_batch(&k) {
                self.current.remove(&k);
                self.missed.insert(k.clone());
                self.absent.push(k);
            }
        }
        self.absent.sort_unstable();
        self.absent.dedup();
        self.regroup();
    }

    /// The keys found absent that the engine is to be asked about now,
    /// sorted: once each.
    pub fn found_absent(&mut self) -> Vec<Key> {
        std::mem::take(&mut self.absent)
    }

    /// The batch's own copy of changed key `k`.
    pub fn changed_key(&self, k: &[u8]) -> Option<Key> {
        self.changed.get(k).cloned()
    }

    /// Whether `k` is a key of the batch, pulled in or not.
    pub fn in_batch(&self, k: &[u8]) -> bool {
        self.changed.contains(k) || self.deleted.contains(k)
    }

    /// The keys pulled in so far.
    pub fn pulled(&self) -> &BTreeSet<Key> {
        &self.pulled
    }

    /// The inputs outside the batch that round 2 reads at upstream's head.
    pub fn current(&self) -> &BTreeSet<Key> {
        &self.current
    }

    /// How many keys of `output` changed key `k`'s round-1 call returned.
    pub fn claimed(&self, k: &[u8], output: &[u8]) -> usize {
        match self.first.get(k) {
            Some(Ran::Ok(by)) => of(by, output).map_or(0, Vec::len),
            _ => 0,
        }
    }

    /// How many keys of `output` round-2 call `c` returned.
    pub fn claimed_second(&self, c: usize, output: &[u8]) -> usize {
        match self.second.get(c) {
            Some(Ran::Ok(by)) => of(by, output).map_or(0, Vec::len),
            _ => 0,
        }
    }

    /// Round 1's results for some changed keys: given once each.
    pub fn first(&mut self, ran: BTreeMap<Key, Ran>) {
        self.regroup();
        for (k, r) in ran {
            let k = self.changed.get(&k).cloned().unwrap_or(k);
            self.first.insert(k, r);
        }
    }

    /// The changed keys whose round-1 call is still to make: pulled in since
    /// the last [`Resolver::first`].
    pub fn pending(&self) -> Vec<Key> {
        self.changed
            .iter()
            .filter(|k| !self.first.contains_key(*k))
            .cloned()
            .collect()
    }

    /// The keys of output `o` that changed key `k`'s call returned, if it
    /// returned `o`; None for a call that failed or is still to make.
    fn returns(&self, k: &[u8], o: &[u8]) -> Option<Option<&Vec<Key>>> {
        match self.first.get(k) {
            Some(Ran::Ok(by)) => Some(of(by, o)),
            _ => None,
        }
    }

    /// The batch's keys or calls changed: so may its output keys, its
    /// groups, and what round 2 does.
    fn regroup(&mut self) {
        self.joined = OnceLock::new();
        self.to_ask = true;
        self.fates.clear();
        self.calls.clear();
    }

    fn joined(&self) -> (&Index, &Groups) {
        let (ix, g) = self.joined.get_or_init(|| {
            let ix = self.index();
            let g = self.groups(&ix);
            (ix, g)
        });
        (ix, g)
    }

    fn index(&self) -> Index {
        let mut keys: Vec<Key> = Vec::with_capacity(self.changed.len() + self.deleted.len());
        let mut slots = vec![];
        let (mut del, mut chg) = (
            self.deleted.iter().peekable(),
            self.changed.iter().peekable(),
        );
        // Disjoint and sorted: one merge, each key's place its rank.
        while let Some((k, deleted)) = match (del.peek(), chg.peek()) {
            (Some(a), Some(b)) if a < b => del.next().map(|k| (k, true)),
            (_, Some(_)) => chg.next().map(|k| (k, false)),
            (Some(_), None) => del.next().map(|k| (k, true)),
            (None, None) => None,
        } {
            let member = keys.len() as u32;
            keys.push(k.clone());
            for (o, xs) in self.stored.get(k).into_iter().flatten() {
                // A key that ran keeps what it claimed of an output it did not return.
                let changes = deleted || self.returns(k, o).is_none_or(|r| r.is_some());
                slots.extend(xs.iter().map(|x| Slot {
                    o: o.clone(),
                    x: x.clone(),
                    before: true,
                    member,
                    changes,
                }));
            }
            if let Some(Ran::Ok(by)) = self.first.get(k) {
                for (o, xs) in by {
                    slots.extend(xs.iter().map(|x| Slot {
                        o: o.clone(),
                        x: x.clone(),
                        before: false,
                        member,
                        changes: true,
                    }));
                }
            }
        }
        slots.sort_unstable_by(|a, b| {
            (&a.o, &a.x, a.before, a.member).cmp(&(&b.o, &b.x, b.before, b.member))
        });
        Index { keys, slots }
    }

    fn groups(&self, ix: &Index) -> Groups {
        let mut g = Groups {
            parent: (0..ix.keys.len() as u32).collect(),
        };
        for e in ix.entries().filter(|e| e.touched) {
            let mut first = None;
            for s in e.now.iter().chain(e.before) {
                let i = s.member as usize;
                match first {
                    None => first = Some(i),
                    Some(f) => g.join(f, i),
                }
            }
        }
        g
    }

    /// The batch keys whose round 1 did not succeed, with their outcome.
    fn first_failures(&self) -> BTreeMap<Key, Outcome> {
        let mut bad = BTreeMap::new();
        for k in &self.changed {
            let o = match self.first.get(k) {
                Some(Ran::Ok(_)) => continue,
                Some(Ran::Failed) => Outcome::Failed(Why::Call),
                Some(Ran::Held) => Outcome::Held,
                Some(Ran::Interrupted) | None => Outcome::Interrupted,
            };
            bad.insert(k.clone(), o);
        }
        bad
    }

    /// The groups (by root) with a key that did not succeed in round 1.
    fn failing(&self, ix: &Index, g: &Groups, bad: &BTreeMap<Key, Outcome>) -> BTreeSet<usize> {
        bad.keys().map(|k| g.of(ix, k)).collect()
    }

    /// The touched keys of groups with no failure yet whose claimants are
    /// not known, (output, key) sorted: the engine answers them, with what it
    /// says of each claimant outside the batch ([`Resolver::answer`]).
    pub fn asked(&mut self) -> &[(Key, Key)] {
        if !self.to_ask {
            // What it would ask was asked and answered: the output keys
            // touched and the groups failing change only with a regroup.
            self.asking.clear();
            self.unnamed.clear();
            return &self.asking;
        }
        let (ix, g) = self.joined();
        let failing = self.failing(ix, g, &self.first_failures());
        let mut asking = vec![];
        let mut unnamed = vec![];
        for e in ix.entries().filter(|e| e.touched) {
            let pair = (&**e.o, &**e.x);
            if self
                .answered
                .binary_search_by(|(o, x)| (&**o, &**x).cmp(&pair))
                .is_ok()
            {
                continue;
            }
            if failing.contains(&g.root(e.member())) {
                continue;
            }
            asking.push((e.o.clone(), e.x.clone()));
            if e.before.is_empty() {
                unnamed.push((e.o.clone(), e.x.clone()));
            }
        }
        self.asking = asking;
        self.unnamed = unnamed;
        &self.asking
    }

    /// Of the keys [`Resolver::asked`] last named, those no batch key's
    /// stored links name, sorted.
    pub fn unnamed(&self) -> &[(Key, Key)] {
        &self.unnamed
    }

    /// The engine's answer to [`Resolver::asked`]: the claimants of the keys
    /// asked, as stored (those with none left out), and what it says of each
    /// claimant outside the batch. An owed one joins the batch.
    pub fn answer(&mut self, claimants: &Claimants, outside: BTreeMap<Owned, Outside>) {
        let asking = std::mem::take(&mut self.asking);
        self.to_ask = false; // a key it pulls in regroups
        for (o, x) in &asking {
            if let Some(ins) = claimants.get(&o[..]).and_then(|by| by.get(&x[..])) {
                let ins = ins.iter().map(|i| shared(i)).collect();
                self.claimants.insert((o.clone(), x.clone()), ins);
            }
        }
        // Both sorted: one merge.
        let mut merged = Vec::with_capacity(self.answered.len() + asking.len());
        let (mut a, mut b) = (
            std::mem::take(&mut self.answered).into_iter().peekable(),
            asking.into_iter().peekable(),
        );
        loop {
            let next = match (a.peek(), b.peek()) {
                (Some(x), Some(y)) if x <= y => a.next(),
                (Some(_), Some(_)) | (None, Some(_)) => b.next(),
                (Some(_), None) => a.next(),
                (None, None) => break,
            };
            merged.extend(next);
        }
        merged.dedup();
        self.answered = merged;
        for (k, verdict) in outside {
            if self.in_batch(&k) {
                continue;
            }
            let k = shared(&k);
            let (lists, deleted) = match verdict {
                Outside::Current => {
                    self.current.insert(k);
                    continue;
                }
                Outside::Changed(lists) => (lists, false),
                Outside::Deleted(lists) => (lists, true),
            };
            self.current.remove(&k);
            self.regroup();
            if !lists.is_empty() {
                self.stored.insert(k.clone(), stored_of(&lists));
            }
            self.pulled.insert(k.clone());
            if deleted {
                self.deleted.insert(k);
            } else {
                self.changed.insert(k);
            }
        }
    }

    /// The inputs of output key `e`: the keys of `C` whose call returns it,
    /// the changed keys whose stored links name it on an output their call
    /// did not return, and its claimants outside the batch.
    fn inputs(&self, e: &Entry) -> Vec<Key> {
        let mut ins: Vec<Key> = e
            .now
            .iter()
            .map(|s| e.keys[s.member as usize].clone())
            .collect();
        for s in e.before {
            let k = &e.keys[s.member as usize];
            if self.changed.contains(k) && self.returns(k, e.o).is_some_and(|r| r.is_none()) {
                ins.push(k.clone());
            }
        }
        if !self.claimants.is_empty() {
            let pair = (e.o.clone(), e.x.clone());
            for k in self.claimants.get(&pair).into_iter().flatten() {
                if !self.in_batch(k) {
                    debug_assert!(
                        self.current.contains(k),
                        "an input outside the batch is answered"
                    );
                    ins.push(k.clone());
                }
            }
        }
        ins.sort_unstable();
        ins.dedup();
        ins
    }

    /// Decides each touched key of a group with no failure yet, and returns
    /// the round-2 calls to make, in order. A conflict fails its group.
    pub fn plan(&mut self) -> &[Call] {
        let (ix, g) = self.joined();
        let mut failing = self.failing(ix, g, &self.first_failures());
        let mut fates: Vec<Fated> = vec![];
        let mut wanted: Vec<((Key, Key), Vec<Key>, usize)> = vec![];
        for e in ix.entries().filter(|e| e.touched) {
            let root = g.root(e.member());
            if failing.contains(&root) {
                continue;
            }
            let inputs = self.inputs(&e);
            let fate = match &inputs[..] {
                [] => Fate::Remove,
                [k] if e.claimed_now(k) => Fate::Take(k.clone()),
                [_, _, ..] if !self.several => {
                    failing.insert(root);
                    Fate::Conflict(inputs)
                }
                _ => {
                    wanted.push(((e.o.clone(), e.x.clone()), inputs, root));
                    continue;
                }
            };
            fates.push(Fated {
                o: e.o.clone(),
                x: e.x.clone(),
                root,
                fate,
            });
        }
        let mut calls: Vec<Call> = vec![];
        let mut by_inputs: BTreeMap<Vec<Key>, usize> = BTreeMap::new();
        for (pair, inputs, root) in wanted {
            if failing.contains(&root) {
                continue; // a conflict failed its group
            }
            let at = *by_inputs.entry(inputs.clone()).or_insert(calls.len());
            if at == calls.len() {
                calls.push(Call {
                    inputs,
                    wants: vec![],
                });
            }
            calls[at].wants.push(pair.clone());
            let (o, x) = pair;
            fates.push(Fated {
                o,
                x,
                root,
                fate: Fate::Called(at),
            });
        }
        fates.sort_unstable_by(|a, b| (&a.o, &a.x).cmp(&(&b.o, &b.x)));
        self.fates = fates;
        self.calls = calls;
        self.second = vec![Ran::Interrupted; self.calls.len()];
        &self.calls
    }

    /// Round 2's results, one per call [`Resolver::plan`] returned, in order.
    pub fn second(&mut self, ran: Vec<Ran>) {
        self.second = ran;
    }

    /// What the batch does, the store having refused `refused` (output,
    /// key): each refused key's group wrote nothing.
    pub fn decide(&self, refused: &BTreeSet<(Key, Key)>) -> Decision {
        let (ix, g) = self.joined();
        let mut own = self.first_failures();
        // Conflicts: the batch's keys among the inputs fail for it.
        for Fated { o, x, fate, .. } in &self.fates {
            if let Fate::Conflict(inputs) = fate {
                for k in inputs.iter().filter(|k| self.in_batch(k)) {
                    own.entry(k.clone()).or_insert_with(|| {
                        Outcome::Failed(Why::Conflict {
                            output: o.clone(),
                            key: x.clone(),
                            inputs: inputs.clone(),
                        })
                    });
                }
            }
        }
        // Each group's cause, the worst there is: its keys' own outcomes
        // first, in key order, then its computations, then refusals.
        let mut causes: BTreeMap<usize, (u8, Cause)> = BTreeMap::new();
        let mut raise = |root: usize, rank: u8, c: Cause| {
            let worse = causes.get(&root).is_none_or(|(r, _)| rank > *r);
            if rank > 0 && worse {
                causes.insert(root, (rank, c));
            }
        };
        for (k, o) in &own {
            raise(g.of(ix, k), o.rank(), Cause::Key(k.clone()));
        }
        // A conflict among inputs all outside the batch (a deleted key leaves
        // its output key to two others, after a redeploy took `dict` away):
        // no batch key fails for it on its own, so it is its group's cause.
        for (i, Fated { root, fate, .. }) in self.fates.iter().enumerate() {
            if let Fate::Conflict(inputs) = fate {
                if !inputs.iter().any(|k| self.in_batch(k)) {
                    raise(*root, 3, Cause::Conflict(i));
                }
            }
        }
        let member =
            |o: &Key, x: &Key| -> usize { g.root(ix.get(o, x).expect("a touched key").member()) };
        for Fated { o, x, root, fate } in &self.fates {
            if let Fate::Called(c) = fate {
                let ran = self.second.get(*c).unwrap_or(&Ran::Interrupted);
                raise(
                    *root,
                    rank_of(ran),
                    Cause::Computing(o.clone(), x.clone(), *c),
                );
            }
        }
        for (o, x) in refused {
            if ix.get(o, x).is_some_and(|e| e.touched) {
                raise(member(o, x), 3, Cause::Refused(o.clone(), x.clone()));
            }
        }
        // The touched keys of the groups that fail, and for each of their keys
        // the ones that join it to its group, in order.
        let failed: Vec<Entry> = if causes.is_empty() {
            vec![]
        } else {
            ix.entries()
                .filter(|e| e.touched && causes.contains_key(&g.root(e.member())))
                .collect()
        };
        let mut via: BTreeMap<u32, Vec<usize>> = BTreeMap::new();
        for (i, e) in failed.iter().enumerate() {
            for s in e.now.iter().chain(e.before) {
                let joins = via.entry(s.member).or_default();
                if joins.last() != Some(&i) {
                    joins.push(i);
                }
            }
        }

        let mut d = Decision::default();
        for k in self.changed.iter().chain(&self.deleted) {
            let outcome = match own.get(k) {
                Some(o) => o.clone(),
                None if causes.is_empty() && self.deleted.contains(k) => Outcome::Removed,
                None if causes.is_empty() => Outcome::Ok,
                None => match causes.get(&g.of(ix, k)) {
                    None if self.deleted.contains(k) => Outcome::Removed,
                    None => Outcome::Ok,
                    Some((_, cause)) => {
                        // The touched key it shares with its cause, where it shares one; else
                        // the first that joins it to the group.
                        let place = ix.place(k) as u32;
                        let joins: &[usize] = via.get(&place).map_or(&[], |v| v);
                        let named = match cause {
                            Cause::Key(by) => {
                                let by = ix.place(by);
                                joins.iter().find(|&&i| failed[i].names(by))
                            }
                            _ => None,
                        };
                        let e = &failed[*named.or(joins.first()).expect("joined to its group")];
                        let (output, key) = (e.o.clone(), e.x.clone());
                        match cause {
                            Cause::Key(by) => match &own[by] {
                                Outcome::Failed(_) => Outcome::Failed(Why::Blocked {
                                    output,
                                    key,
                                    by: by.clone(),
                                }),
                                o => o.clone(),
                            },
                            Cause::Computing(o, x, c) => match &self.second[*c] {
                                Ran::Held => Outcome::Held,
                                Ran::Interrupted => Outcome::Interrupted,
                                _ => Outcome::Failed(Why::Computing {
                                    output: o.clone(),
                                    key: x.clone(),
                                    call: *c,
                                }),
                            },
                            Cause::Refused(o, x) => Outcome::Failed(Why::Refused {
                                output: o.clone(),
                                key: x.clone(),
                            }),
                            Cause::Conflict(i) => {
                                let Fated { o, x, fate, .. } = &self.fates[*i];
                                let Fate::Conflict(inputs) = fate else {
                                    unreachable!("a conflict's cause names a conflict")
                                };
                                Outcome::Failed(Why::Conflict {
                                    output: o.clone(),
                                    key: x.clone(),
                                    inputs: inputs.clone(),
                                })
                            }
                        }
                    }
                },
            };
            // A key a read missed, its group not committing: nothing about it changed.
            let outcome = match outcome {
                Outcome::Removed | Outcome::Ok => outcome,
                _ if self.missed.contains(k) => Outcome::Held,
                _ => outcome,
            };
            d.outcomes.insert(k.clone(), outcome);
        }

        // What the groups that commit write.
        let mut placed: Vec<(&Key, usize, &Key)> = vec![];
        for Fated { o, x, root, fate } in &self.fates {
            let root = *root;
            if causes.contains_key(&root) {
                continue;
            }
            let source = match fate {
                Fate::Remove => None,
                Fate::Take(k) => Some(Source::First(k.clone())),
                Fate::Conflict(_) => unreachable!("a conflict fails its group"),
                Fate::Called(c) => match &self.second[*c] {
                    Ran::Ok(by) => match of(by, o) {
                        None => continue, // not returned: not changed
                        Some(keys) if keys.binary_search(x).is_err() => None,
                        Some(_) => Some(Source::Second(*c)),
                    },
                    _ => unreachable!("a failing call fails its group"),
                },
            };
            match source {
                None => {
                    d.removes.entry(o.clone()).or_default().insert(x.clone());
                }
                Some(s) => {
                    d.writes.entry(o.clone()).or_default().insert(x.clone(), s);
                }
            }
            placed.push((o, root, x));
        }
        placed.sort_unstable();
        for run in placed.chunk_by(|a, b| a.0 == b.0 && a.1 == b.1) {
            if run.len() > 1 {
                let by = d.groups.entry(run[0].0.clone()).or_default();
                by.extend(run.iter().map(|(_, root, x)| ((*x).clone(), *root as u32)));
            }
        }
        // A group that did not commit is tied by its cause, named on each
        // record that is not its key's own failure: blocked, canceled,
        // or a conflict, where a new claim may be all that joins
        // the keys. A key's own failure (its call, a computation, a refusal)
        // names nothing: the stored links bring such keys together again
        // once one of them succeeds. The cause keeps a record: the key whose
        // own outcome is the group's, or else its least key that is not
        // unchanged (a key a key list or `all` took as it is keeps none).
        for (root, (_, cause)) in &causes {
            let members: Vec<&Key> = self
                .changed
                .iter()
                .chain(&self.deleted)
                .filter(|k| g.of(ix, k) == *root)
                .collect();
            let keeps = |k: &Key| {
                !self.unchanged.contains(k)
                    && !matches!(
                        d.outcomes.get(k),
                        None | Some(Outcome::Ok | Outcome::Removed | Outcome::Held)
                    )
            };
            let ties = |k: &Key| {
                matches!(
                    d.outcomes.get(k),
                    Some(
                        Outcome::Failed(Why::Blocked { .. } | Why::Conflict { .. })
                            | Outcome::Interrupted
                    )
                )
            };
            let head = match cause {
                Cause::Key(k) if keeps(k) => Some(k),
                _ => members.iter().copied().filter(|k| keeps(k)).min(),
            };
            let Some(head) = head else { continue };
            for k in members {
                if k != head && keeps(k) && ties(k) {
                    d.by.insert(k.clone(), head.clone());
                }
            }
        }
        d.links = self.links(&d.outcomes);
        d
    }

    /// The links' entries the batch changes, encoded ([`super::encode_delta`]):
    /// a deleted key's goes once it is removed; a called key's becomes its
    /// claims once it is ok.
    fn links(&self, outcomes: &BTreeMap<Key, Outcome>) -> Vec<u8> {
        let mut keys: Vec<&Key> = vec![];
        let mut values = Enc::new(); // each key's entry, tagged
        let mut lists = Enc::new();
        let (mut del, mut chg) = (
            self.deleted.iter().peekable(),
            self.changed.iter().peekable(),
        );
        let none: Stored = vec![];
        let mut now: Vec<(&Key, &[Key])> = vec![];
        // Disjoint and sorted: one merge, in key order.
        while let Some(k) = match (del.peek(), chg.peek()) {
            (Some(a), Some(b)) if a < b => del.next(),
            (_, Some(_)) => chg.next(),
            (Some(_), None) => del.next(),
            (None, None) => None,
        } {
            let was = self.stored.get(k);
            if self.deleted.contains(k) {
                // Its entry goes (the commit finds whether it has one).
                if outcomes.get(k) == Some(&Outcome::Removed) {
                    keys.push(k);
                    super::put_entry(&mut values, None);
                }
                continue;
            }
            let Some(Ran::Ok(by)) = self.first.get(k) else {
                continue;
            };
            if outcomes.get(k) != Some(&Outcome::Ok) {
                continue;
            }
            let was = was.unwrap_or(&none);
            // What it stored, each output it returned replaced, or dropped when empty.
            now.clear();
            let (mut w, mut b) = (was.iter().peekable(), by.iter().peekable());
            loop {
                match (w.peek(), b.peek()) {
                    (Some((wo, _)), Some((bo, _))) if wo < bo => {
                        let (o, xs) = w.next().expect("peeked");
                        now.push((o, xs));
                    }
                    (Some((wo, _)), Some((bo, _))) if wo == bo => {
                        w.next();
                        let (o, xs) = b.next().expect("peeked");
                        if !xs.is_empty() {
                            now.push((o, xs));
                        }
                    }
                    (_, Some(_)) => {
                        let (o, xs) = b.next().expect("peeked");
                        if !xs.is_empty() {
                            now.push((o, xs));
                        }
                    }
                    (Some(_), None) => {
                        let (o, xs) = w.next().expect("peeked");
                        now.push((o, xs));
                    }
                    (None, None) => break,
                }
            }
            // Every key processed has an entry, empty when it feeds only
            // outputs keyed like the input: the links' keys are the input
            // keys the partition holds.
            let same = self.stored.contains_key(k)
                && now.len() == was.len()
                && now
                    .iter()
                    .zip(was)
                    .all(|((o, xs), (wo, wxs))| *o == wo && *xs == &wxs[..]);
            if same {
                continue;
            }
            lists.buf.clear();
            super::put_lists(&mut lists, now.iter().map(|(o, xs)| (&***o, *xs)));
            super::put_entry(&mut values, Some(&lists.buf));
            keys.push(k);
        }
        let mut e = Enc::new();
        super::put_keys(&mut e, &keys);
        e.buf.extend_from_slice(&values.buf);
        // Each touched key whose one input before is no key of the delta: its
        // owner, which the inverse (keys of two inputs or more) does not hold.
        let (ix, _) = self.joined();
        let mut owners: Vec<(&Key, &Key, &Key)> = vec![];
        let mut ins: Vec<&Key> = vec![];
        for en in ix.entries().filter(|en| en.touched) {
            ins.clear();
            if let Some(c) = self.claimants.get(&(en.o.clone(), en.x.clone())) {
                ins.extend(c.iter());
            }
            ins.extend(en.before.iter().map(|sl| &ix.keys[sl.member as usize]));
            ins.sort_unstable();
            ins.dedup();
            if let [one] = ins[..] {
                if keys.binary_search(&one).is_err() {
                    owners.push((en.o, en.x, one));
                }
            }
        }
        super::put_owners(
            &mut e,
            owners.into_iter().map(|(o, x, k)| (&o[..], &x[..], &k[..])),
        );
        e.buf
    }
}
