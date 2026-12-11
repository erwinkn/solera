//! The re-keyed batch resolver (`solera_tracking::links::resolve`,
//! docs/per-key-processing.md §17), against a brute-force model of its
//! rules. The partition holds one version of each input key; after every
//! batch, whatever its keys, the failures and refusals on the way, its
//! outputs and links are exactly what a fresh run over those versions
//! produces. Once every owed key is processed, they are what a fresh run
//! over the current inputs produces. Upstream may go back to the version
//! the partition holds at any time: the key is owed no more (KEY-3).

use std::collections::{BTreeMap, BTreeSet};

use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};
use solera_tracking::links::resolve::Key;
use solera_tracking::links::resolve::{
    self, Outcome, Outside, Ran, Resolver, Returned, Source, Why,
};
use solera_tracking::links::{Claimants, Lists};
use solera_tracking::progress::Key as Owned;

const OUTPUTS: [&str; 2] = ["o", "p"];

fn k(s: &str) -> Key {
    s.as_bytes().into()
}

/// A key as the links and the claimants hold it.
fn owned(s: &str) -> Owned {
    s.as_bytes().into()
}

fn s(k: &[u8]) -> String {
    String::from_utf8(k.to_vec()).unwrap()
}

/// Output -> keys.
type Claims = BTreeMap<String, BTreeSet<String>>;

/// An input key upstream: its version, and the output keys a call given it
/// alone returns. A version names one content.
#[derive(Clone, Debug, PartialEq)]
struct Value {
    version: u32,
    claims: Claims,
}

type Upstream = BTreeMap<String, Value>;
/// Output -> key -> value.
type Rows = BTreeMap<String, BTreeMap<String, String>>;

/// The asset: given `inputs`, each output key some input claims, its value
/// naming the inputs that claim it, at their versions.
fn call(up: &Upstream, inputs: &[String]) -> Rows {
    let mut out = Rows::new();
    for o in OUTPUTS {
        let by = out.entry(o.to_string()).or_default();
        for i in inputs {
            for x in up[i].claims.get(o).into_iter().flatten() {
                let v = by.entry(x.clone()).or_default();
                v.push_str(&format!("{i}@{};", up[i].version));
            }
        }
    }
    out
}

fn returned(rows: &Rows) -> Returned {
    resolve::returned(
        rows.iter()
            .map(|(o, by)| (k(o), by.keys().map(|x| k(x)).collect())),
    )
}

/// Links as the model keeps them: input key -> output -> keys, none empty.
type Links = BTreeMap<String, Claims>;

fn lists(c: &Claims) -> Lists {
    c.iter()
        .map(|(o, ks)| (owned(o), ks.iter().map(|x| owned(x)).collect()))
        .collect()
}

fn claims(l: &Lists) -> Claims {
    l.iter()
        .map(|(o, ks)| (s(o), ks.iter().map(|x| s(x)).collect()))
        .collect()
}

/// What a fresh run over `up` produces: rule 1 to rule 3, directly.
fn fresh(up: &Upstream) -> (Rows, Links) {
    let mut rows = Rows::new();
    let mut links = Links::new();
    for (i, v) in up {
        let c: Claims = v
            .claims
            .iter()
            .filter(|(_, ks)| !ks.is_empty())
            .map(|(o, ks)| (o.clone(), ks.clone()))
            .collect();
        if !c.is_empty() {
            links.insert(i.clone(), c);
        }
    }
    for o in OUTPUTS {
        let mut inputs: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (i, v) in up {
            for x in v.claims.get(o).into_iter().flatten() {
                inputs.entry(x.clone()).or_default().push(i.clone());
            }
        }
        for (x, ins) in inputs {
            let v = call(up, &ins)[o][&x].clone();
            rows.entry(o.to_string()).or_default().insert(x, v);
        }
    }
    (rows, links)
}

/// The engine and the worker, as far as a re-keyed asset goes.
#[derive(Default)]
struct System {
    up: Upstream,
    /// The version of each key the partition holds: the one its last
    /// success processed (none for a key never processed, or removed).
    processed: Upstream,
    rows: Rows,
    links: Links,
    several: bool,
    versions: u32,
    /// Keys pulled into a batch so far, for the tests that ask for some.
    pulled: usize,
}

/// What the store does with a batch's write.
#[derive(Clone, Copy, PartialEq)]
enum Store {
    Takes,
    /// Refuses some output keys at random, and with each its whole group.
    Refuses(f64),
}

impl System {
    /// The keys upstream holds at another version than the partition.
    fn owed(&self) -> BTreeSet<String> {
        self.up
            .keys()
            .chain(self.processed.keys())
            .filter(|i| self.up.get(*i) != self.processed.get(*i))
            .cloned()
            .collect()
    }

    /// The stored claimants of `asked`, as the engine reads them from the
    /// links backwards.
    fn claimants(&self, asked: &BTreeMap<Owned, BTreeSet<Owned>>) -> Claimants {
        let mut found = Claimants::new();
        for (i, c) in &self.links {
            for (o, ks) in c {
                let Some(want) = asked.get(&owned(o)) else {
                    continue;
                };
                for x in ks.iter().filter(|x| want.contains(&owned(x))) {
                    found
                        .entry(owned(o))
                        .or_default()
                        .entry(owned(x))
                        .or_default()
                        .push(owned(i));
                }
            }
        }
        found
    }

    /// What the engine says of a claimant outside the batch.
    fn verdict(&self, i: &str) -> Outside {
        let stored = self.links.get(i).map(lists).unwrap_or_default();
        if self.up.get(i) == self.processed.get(i) {
            Outside::Current
        } else if self.up.contains_key(i) {
            Outside::Changed(stored)
        } else {
            Outside::Deleted(stored)
        }
    }

    fn run(&self, c: &str, fail: &mut dyn FnMut() -> bool) -> Ran {
        if fail() {
            Ran::Failed
        } else {
            Ran::Ok(returned(&call(&self.up, &[c.to_string()])))
        }
    }

    /// Processes `batch` (owed keys); `fail` says whether each call fails.
    fn process(
        &mut self,
        batch: &BTreeSet<String>,
        fail: &mut dyn FnMut() -> bool,
        store: Store,
        rng: &mut SmallRng,
    ) {
        let changed: BTreeSet<Key> = batch
            .iter()
            .filter(|b| self.up.contains_key(*b))
            .map(|b| k(b))
            .collect();
        let deleted: BTreeSet<Key> = batch
            .iter()
            .filter(|b| !self.up.contains_key(*b))
            .map(|b| k(b))
            .collect();
        let stored = batch
            .iter()
            .filter_map(|b| self.links.get(b).map(|c| (owned(b), lists(c))))
            .collect();
        let mut r = Resolver::new(self.several, changed.clone(), deleted, stored);
        let first = changed
            .iter()
            .map(|c| (c.clone(), self.run(&s(c), fail)))
            .collect();
        r.first(first);
        for _ in 0..100 {
            let asked = asked(&mut r);
            if asked.is_empty() {
                break;
            }
            let claimants = self.claimants(&asked);
            let mut outside = BTreeMap::new();
            for ins in claimants.values().flat_map(|by| by.values()) {
                for i in ins.iter().filter(|i| !r.in_batch(i)) {
                    outside.insert(i.clone(), self.verdict(&s(i)));
                }
            }
            r.answer(&claimants, outside);
            let more = r
                .pending()
                .into_iter()
                .map(|c| (c.clone(), self.run(&s(&c), fail)))
                .collect();
            r.first(more);
        }
        assert!(
            asked(&mut r).is_empty() && r.pending().is_empty(),
            "the pull settles"
        );
        self.pulled += r.pulled().len();
        for i in r.pulled() {
            assert!(
                self.up.get(&s(i)) != self.processed.get(&s(i)),
                "only owed keys are pulled in"
            );
        }
        let calls = r.plan().to_vec();
        for c in &calls {
            for i in &c.inputs {
                let i = s(i);
                assert!(
                    r.in_batch(i.as_bytes()) || self.up.get(&i) == self.processed.get(&i),
                    "an input outside the batch is read at the version the partition holds"
                );
            }
        }
        let second = calls
            .iter()
            .map(|c| {
                if fail() {
                    Ran::Failed
                } else {
                    let ins: Vec<String> = c.inputs.iter().map(|i| s(i)).collect();
                    Ran::Ok(returned(&call(&self.up, &ins)))
                }
            })
            .collect();
        r.second(second);
        let mut d = r.decide(&BTreeSet::new());
        if let Store::Refuses(p) = store {
            // The store writes each group under a savepoint: a refused key
            // takes its group's other keys with it.
            let mut refused: BTreeSet<(Key, Key)> = BTreeSet::new();
            for (o, by) in &d.writes {
                for x in by.keys() {
                    if !rng.random_bool(p) {
                        continue;
                    }
                    refused.insert((o.clone(), x.clone()));
                    if let Some(g) = d.groups.get(o).and_then(|g| g.get(x)) {
                        for (y, h) in &d.groups[o] {
                            if h == g {
                                refused.insert((o.clone(), y.clone()));
                            }
                        }
                    }
                }
            }
            if !refused.is_empty() {
                d = r.decide(&refused);
                for (o, x) in &refused {
                    let written = d.writes.get(o).is_some_and(|by| by.contains_key(x));
                    let removed = d.removes.get(o).is_some_and(|by| by.contains(x));
                    assert!(!written && !removed, "a refused group writes nothing");
                }
            }
        }
        for (o, by) in &d.writes {
            for (x, src) in by {
                let ins = match src {
                    Source::First(i) => vec![s(i)],
                    Source::Second(c) => calls[*c].inputs.iter().map(|i| s(i)).collect(),
                };
                let v = call(&self.up, &ins)[&s(o)][&s(x)].clone();
                self.rows.entry(s(o)).or_default().insert(s(x), v);
            }
        }
        for (o, xs) in &d.removes {
            for x in xs {
                self.rows.entry(s(o)).or_default().remove(&s(x));
            }
        }
        self.rows.retain(|_, by| !by.is_empty());
        for (i, l) in &delta(&d) {
            if l.is_empty() {
                self.links.remove(&s(i));
            } else {
                self.links.insert(s(i), claims(l));
            }
        }
        for (b, o) in &d.outcomes {
            let b = s(b);
            match o {
                Outcome::Ok => {
                    self.processed.insert(b.clone(), self.up[&b].clone());
                }
                Outcome::Removed => {
                    self.processed.remove(&b);
                }
                _ => {}
            }
        }
    }

    /// The partition's outputs and links are a fresh run over the versions
    /// it holds.
    fn check(&self, seed: u64) {
        let (rows, links) = fresh(&self.processed);
        assert_eq!(self.rows, rows, "seed {seed}: rows");
        assert_eq!(self.links, links, "seed {seed}: links");
    }

    /// `key` upstream goes back to the version the partition holds: owed
    /// no more, its failure moot.
    fn revert(&mut self, key: &str) {
        match self.processed.get(key) {
            Some(v) => self.up.insert(key.to_string(), v.clone()),
            None => self.up.remove(key),
        };
    }

    /// Every owed key processed, in batches of random size, no call failing.
    fn settle(&mut self, rng: &mut SmallRng, seed: u64) {
        for _ in 0..1000 {
            let owed = self.owed();
            if owed.is_empty() {
                return;
            }
            let batch = take(rng, &owed);
            self.process(&batch, &mut || false, Store::Takes, rng);
            self.check(seed);
        }
        panic!("owed keys never settle: {:?}", self.owed());
    }
}

/// A random batch of `owed`: some of its keys, in key order as the planner
/// takes them, or any of them.
fn take(rng: &mut SmallRng, owed: &BTreeSet<String>) -> BTreeSet<String> {
    let size = rng.random_range(1..=owed.len());
    if rng.random_bool(0.5) {
        owed.iter().take(size).cloned().collect()
    } else {
        let mut batch: BTreeSet<String> = owed
            .iter()
            .filter(|_| rng.random_bool(0.5))
            .cloned()
            .collect();
        if batch.is_empty() {
            batch.insert(owed.iter().next().unwrap().clone());
        }
        batch
    }
}

fn random_claims(rng: &mut SmallRng, overlap: bool, me: usize) -> Claims {
    let mut c = Claims::new();
    for o in OUTPUTS {
        let n = rng.random_range(0..=3);
        let ks: BTreeSet<String> = (0..n)
            .map(|_| {
                if overlap {
                    format!("X{}", rng.random_range(0..6))
                } else {
                    format!("X{me}.{}", rng.random_range(0..3))
                }
            })
            .collect();
        c.insert(o.to_string(), ks);
    }
    c
}

/// Changes upstream at random: a key changes (perhaps what it claims), is
/// added, or is deleted; or an owed key goes back to the version the
/// partition holds, whatever a batch did with it meanwhile.
fn mutate(rng: &mut SmallRng, sys: &mut System, overlap: bool) {
    let i = rng.random_range(0..8);
    let key = format!("i{i}");
    if sys.owed().contains(&key) && rng.random_bool(0.3) {
        sys.revert(&key);
        return;
    }
    sys.versions += 1;
    let version = sys.versions;
    match (sys.up.contains_key(&key), rng.random_range(0..4)) {
        (true, 0) => {
            sys.up.remove(&key);
        }
        (true, 1) => sys.up.get_mut(&key).unwrap().version = version, // same claims, new content
        _ => {
            let claims = random_claims(rng, overlap, i);
            sys.up.insert(key.clone(), Value { version, claims });
        }
    }
}

/// Upstream changes, batches of random keys with failures and refusals on
/// the way, then every owed key settled: checked after every batch.
fn run_model(seed: u64, overlap: bool, several: bool, failures: f64, store: Store) -> usize {
    let mut rng = SmallRng::seed_from_u64(seed);
    let mut sys = System {
        several,
        ..Default::default()
    };
    for _ in 0..rng.random_range(1..30) {
        let owed = sys.owed();
        if owed.is_empty() || rng.random_bool(0.5) {
            mutate(&mut rng, &mut sys, overlap);
        } else {
            let batch = take(&mut rng, &owed);
            let mut fails = SmallRng::seed_from_u64(rng.random());
            let mut refusals = SmallRng::seed_from_u64(rng.random());
            sys.process(
                &batch,
                &mut || fails.random_bool(failures),
                store,
                &mut refusals,
            );
            sys.check(seed);
        }
    }
    sys.settle(&mut rng, seed);
    let (rows, links) = fresh(&sys.up);
    assert_eq!(sys.rows, rows, "seed {seed}: rows at the end");
    assert_eq!(sys.links, links, "seed {seed}: links at the end");
    sys.pulled
}

#[test]
fn any_batches_end_as_a_fresh_run() {
    let pulled: usize = (0..3000)
        .map(|seed| run_model(seed, true, true, 0.0, Store::Takes))
        .sum();
    assert!(pulled > 1000, "owed inputs are pulled in: {pulled}");
}

#[test]
fn any_batches_and_failures_on_the_way_end_as_a_fresh_run() {
    for seed in 0..3000 {
        run_model(seed, true, true, 0.25, Store::Takes);
    }
}

#[test]
fn any_batches_failures_and_refusals_end_as_a_fresh_run() {
    for seed in 0..3000 {
        run_model(seed, true, true, 0.15, Store::Refuses(0.2));
    }
}

/// A key a batch read at the version the partition holds, then reverted
/// upstream to it, whatever batches came between: no key is ever read at
/// another version than the partition holds, so no revert leaves a trace.
#[test]
fn a_key_read_at_head_then_reverted() {
    for seed in 0..3000 {
        let mut rng = SmallRng::seed_from_u64(seed);
        let mut sys = System {
            several: true,
            ..Default::default()
        };
        for _ in 0..rng.random_range(5..40) {
            let owed = sys.owed();
            if owed.is_empty() || rng.random_bool(0.4) {
                mutate(&mut rng, &mut sys, true);
            } else if rng.random_bool(0.4) {
                // Revert every owed key the partition holds otherwise.
                for key in owed {
                    sys.revert(&key);
                }
            } else {
                let batch = take(&mut rng, &owed);
                sys.process(&batch, &mut || false, Store::Takes, &mut rng.clone());
                sys.check(seed);
            }
        }
        sys.settle(&mut rng, seed);
        assert_eq!(
            (sys.rows.clone(), sys.links.clone()),
            fresh(&sys.up),
            "seed {seed}"
        );
    }
}

/// A parameter that takes one value: with no two inputs producing one output
/// key, the same as several.
#[test]
fn one_value_per_call_without_shared_keys_ends_as_a_fresh_run() {
    for seed in 0..2000 {
        run_model(seed, false, false, 0.25, Store::Refuses(0.1));
    }
}

/// The same changes, processed in batches of one, or all at once.
#[test]
fn the_outputs_do_not_depend_on_batch_sizes() {
    for seed in 0..500 {
        let mut rng = SmallRng::seed_from_u64(seed);
        let mut up = Upstream::new();
        for i in 0..6 {
            let claims = random_claims(&mut rng, true, i);
            up.insert(format!("i{i}"), Value { version: 0, claims });
        }
        let mut ends = vec![];
        for size in [1, 2, 6] {
            let mut sys = System {
                several: true,
                up: up.clone(),
                ..Default::default()
            };
            while !sys.owed().is_empty() {
                let batch = sys.owed().iter().take(size).cloned().collect();
                sys.process(&batch, &mut || false, Store::Takes, &mut rng);
                sys.check(seed);
            }
            ends.push((sys.rows, sys.links));
        }
        assert!(ends.windows(2).all(|w| w[0] == w[1]), "seed {seed}");
        assert_eq!(ends[0], fresh(&up), "seed {seed}");
    }
}

// -- pins ------------------------------------------------------------------------

/// The links' entries a decision changes: an entry that goes as empty.
fn delta(d: &resolve::Decision) -> BTreeMap<Owned, Lists> {
    solera_tracking::links::decode_delta(&d.links)
        .unwrap()
        .0
        .into_iter()
        .map(|(k, l)| (k, l.unwrap_or_default()))
        .collect()
}

fn ks(v: &[&str]) -> BTreeSet<Key> {
    v.iter().map(|x| k(x)).collect()
}

fn ret(o: &str, keys: &[&str]) -> Ran {
    Ran::Ok(resolve::returned([(k(o), ks(keys).into_iter().collect())]))
}

fn one(o: &str, x: &[&str]) -> Lists {
    [(owned(o), x.iter().map(|x| owned(x)).collect())]
        .into_iter()
        .collect()
}

fn stored(by: &[(&str, &[&str])]) -> BTreeMap<Owned, Lists> {
    by.iter().map(|(i, x)| (owned(i), one("o", x))).collect()
}

fn claimants(by: &[(&str, &[&str])]) -> Claimants {
    [(
        owned("o"),
        by.iter()
            .map(|(x, ins)| (owned(x), ins.iter().map(|i| owned(i)).collect()))
            .collect(),
    )]
    .into_iter()
    .collect()
}

fn links(by: &[(&str, &[&str])]) -> BTreeMap<Owned, Lists> {
    by.iter()
        .map(|(i, x)| {
            let l = if x.is_empty() {
                Lists::new()
            } else {
                one("o", x)
            };
            (owned(i), l)
        })
        .collect()
}

fn writes(by: &[(&str, Source)]) -> BTreeMap<Key, BTreeMap<Key, Source>> {
    [(k("o"), by.iter().map(|(x, s)| (k(x), s.clone())).collect())]
        .into_iter()
        .collect()
}

/// What the resolver asks, per output.
fn asked(r: &mut Resolver) -> BTreeMap<Owned, BTreeSet<Owned>> {
    let mut by: BTreeMap<Owned, BTreeSet<Owned>> = BTreeMap::new();
    for (o, x) in r.asked() {
        by.entry(o[..].into()).or_default().insert(x[..].into());
    }
    by
}

fn first(r: &mut Resolver, by: Vec<(&str, Ran)>) {
    r.first(by.into_iter().map(|(x, ran)| (k(x), ran)).collect());
}

/// Answers what the resolver asks with `c`, and each claimant outside the
/// batch with `outside` (current when not named).
fn answer(r: &mut Resolver, c: &Claimants, outside: Vec<(&str, Outside)>) {
    let named: BTreeMap<Owned, Outside> = outside.into_iter().map(|(i, v)| (owned(i), v)).collect();
    r.asked();
    let mut found = BTreeMap::new();
    for ins in c.values().flat_map(|by| by.values()) {
        for i in ins.iter().filter(|i| !r.in_batch(i)) {
            found.insert(i.clone(), named.get(i).cloned().unwrap_or(Outside::Current));
        }
    }
    r.answer(c, found);
}

/// KEY-15: `a` returns S1 and S9, `b` returns S9: S1 is `a`'s own, S9 one
/// more call given both. One group: the store writes S1 and S9 together.
#[test]
fn an_output_key_of_several_inputs_is_one_more_call() {
    let mut r = Resolver::new(true, ks(&["a", "b"]), ks(&[]), BTreeMap::new());
    first(
        &mut r,
        vec![("a", ret("o", &["S1", "S9"])), ("b", ret("o", &["S9"]))],
    );
    answer(&mut r, &Claimants::new(), vec![]);
    let calls = r.plan().to_vec();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].inputs, vec![k("a"), k("b")]);
    assert_eq!(calls[0].wants, vec![(k("o"), k("S9"))]);
    r.second(vec![ret("o", &["S1", "S9"])]);
    let d = r.decide(&BTreeSet::new());
    assert_eq!(
        d.writes,
        writes(&[("S1", Source::First(k("a"))), ("S9", Source::Second(0))])
    );
    assert_eq!(delta(&d), links(&[("a", &["S1", "S9"]), ("b", &["S9"])]));
    assert!(d.outcomes.values().all(|o| *o == Outcome::Ok));
    assert_eq!(d.groups[&k("o")].len(), 2);
}

/// Rule 5: `b` deleted, S9 from `a` alone (one call, `a` not owed, read at
/// the version the partition holds); S2, which only `b` produced, removed
/// with no call.
#[test]
fn a_deleted_input_leaves_its_outputs_to_the_others() {
    let mut r = Resolver::new(true, ks(&[]), ks(&["b"]), stored(&[("b", &["S2", "S9"])]));
    let c = claimants(&[("S2", &["b"]), ("S9", &["a", "b"])]);
    answer(&mut r, &c, vec![]);
    let calls = r.plan().to_vec();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].inputs, vec![k("a")]);
    r.second(vec![ret("o", &["S9"])]);
    let d = r.decide(&BTreeSet::new());
    assert_eq!(d.writes, writes(&[("S9", Source::Second(0))]));
    assert_eq!(d.removes[&k("o")], ks(&["S2"]));
    assert_eq!(delta(&d), links(&[("b", &[])]));
    assert_eq!(d.outcomes[&k("b")], Outcome::Removed);
}

/// S9 ← a, b. `a` changes; `b`, outside the batch, is owed (upstream holds
/// it at 6, the partition at 5): `b` joins the batch, is called alone, and
/// S9 is computed from both as upstream has them.
#[test]
fn an_owed_input_is_pulled_into_the_batch() {
    let mut r = Resolver::new(true, ks(&["a"]), ks(&[]), stored(&[("a", &["S9"])]));
    first(&mut r, vec![("a", ret("o", &["S9"]))]);
    let c = claimants(&[("S9", &["a", "b"])]);
    answer(&mut r, &c, vec![("b", Outside::Changed(one("o", &["S9"])))]);
    assert_eq!(r.pending(), vec![k("b")]);
    first(&mut r, vec![("b", ret("o", &["S9", "S3"]))]);
    // S3 is new: its claimants are asked in turn, and it has none.
    assert_eq!(asked(&mut r).get(&owned("o")).map(|x| x.len()), Some(1));
    answer(&mut r, &Claimants::new(), vec![]);
    assert!(asked(&mut r).is_empty() && r.pending().is_empty());
    let calls = r.plan().to_vec();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].inputs, vec![k("a"), k("b")]);
    r.second(vec![ret("o", &["S9", "S3"])]);
    let d = r.decide(&BTreeSet::new());
    assert_eq!(
        d.writes,
        writes(&[("S3", Source::First(k("b"))), ("S9", Source::Second(0))])
    );
    assert_eq!(d.outcomes[&k("b")], Outcome::Ok);
    assert_eq!(delta(&d), links(&[("b", &["S3", "S9"])]));
    assert_eq!(r.pulled(), &ks(&["b"]));
}

/// S9 ← a, b, and `b` deleted upstream, its batch not come: `b` joins `a`'s
/// as a deletion, and S9 is computed from `a` alone.
#[test]
fn an_owed_deletion_is_pulled_into_the_batch() {
    let mut r = Resolver::new(true, ks(&["a"]), ks(&[]), stored(&[("a", &["S9"])]));
    first(&mut r, vec![("a", ret("o", &["S9"]))]);
    let c = claimants(&[("S9", &["a", "b"])]);
    answer(&mut r, &c, vec![("b", Outside::Deleted(one("o", &["S9"])))]);
    assert!(r.pending().is_empty());
    assert!(r.plan().is_empty());
    let d = r.decide(&BTreeSet::new());
    assert_eq!(d.writes, writes(&[("S9", Source::First(k("a")))]));
    assert_eq!(d.outcomes[&k("b")], Outcome::Removed);
    assert_eq!(delta(&d), links(&[("b", &[])]));
}

/// A group fails together: `b`, pulled in, fails; `a` keeps S1, S9 and its
/// links, its outcome naming `b` and S9, the key they share.
#[test]
fn a_group_fails_together() {
    let mut r = Resolver::new(true, ks(&["a", "c"]), ks(&[]), stored(&[("a", &["S9"])]));
    first(
        &mut r,
        vec![("a", ret("o", &["S9", "S1"])), ("c", ret("o", &["S4"]))],
    );
    let c = claimants(&[("S9", &["a", "b"])]);
    answer(&mut r, &c, vec![("b", Outside::Changed(one("o", &["S9"])))]);
    first(&mut r, vec![("b", Ran::Failed)]);
    answer(&mut r, &Claimants::new(), vec![]);
    assert!(r.plan().is_empty());
    let d = r.decide(&BTreeSet::new());
    assert_eq!(d.outcomes[&k("b")], Outcome::Failed(Why::Call));
    assert_eq!(
        d.outcomes[&k("a")],
        Outcome::Failed(Why::Blocked {
            output: k("o"),
            key: k("S9"),
            by: k("b")
        })
    );
    assert_eq!(d.outcomes[&k("c")], Outcome::Ok);
    assert_eq!(d.writes, writes(&[("S4", Source::First(k("c")))]));
    assert_eq!(delta(&d), links(&[("c", &["S4"])]));
}

/// A round-2 call failing on a deleted key's behalf: S9 keeps its rows, `b`
/// fails and keeps its links, so its retry touches S9 again.
#[test]
fn a_second_round_failure_on_a_deleted_key_keeps_it_owed() {
    let mut r = Resolver::new(true, ks(&[]), ks(&["b"]), stored(&[("b", &["S9"])]));
    answer(&mut r, &claimants(&[("S9", &["a", "b"])]), vec![]);
    r.plan();
    r.second(vec![Ran::Failed]);
    let d = r.decide(&BTreeSet::new());
    assert!(d.writes.is_empty() && d.removes.is_empty());
    assert_eq!(
        d.outcomes[&k("b")],
        Outcome::Failed(Why::Computing {
            output: k("o"),
            key: k("S9"),
            call: 0
        })
    );
    assert!(delta(&d).is_empty());
}

/// A cancel in round 1: the key not run changes nothing, and `c`, sharing
/// X with it, stays owed and changes nothing either (Y is not written).
#[test]
fn a_cancel_in_round_one_changes_nothing_for_its_group() {
    let mut r = Resolver::new(true, ks(&["a", "c"]), ks(&[]), stored(&[("a", &["X"])]));
    first(
        &mut r,
        vec![("c", ret("o", &["X", "Y"])), ("a", Ran::Interrupted)],
    );
    assert!(asked(&mut r).is_empty(), "a failing group asks nothing");
    assert!(r.plan().is_empty());
    let d = r.decide(&BTreeSet::new());
    assert!(d.writes.is_empty() && d.removes.is_empty() && delta(&d).is_empty());
    assert_eq!(d.outcomes[&k("a")], Outcome::Interrupted);
    assert_eq!(d.outcomes[&k("c")], Outcome::Interrupted);
}

/// A cancel in round 2: its group keeps its keys: Y (its own) is not
/// written, Z (it fed before) not removed, its links stand.
#[test]
fn a_cancel_in_round_two_keeps_its_group_owed() {
    let mut r = Resolver::new(true, ks(&["a"]), ks(&[]), stored(&[("a", &["Z"])]));
    first(&mut r, vec![("a", ret("o", &["X", "Y"]))]);
    answer(&mut r, &claimants(&[("X", &["b"]), ("Z", &["a"])]), vec![]);
    let calls = r.plan().to_vec();
    assert_eq!(calls[0].inputs, vec![k("a"), k("b")]);
    r.second(vec![Ran::Interrupted]);
    let d = r.decide(&BTreeSet::new());
    assert!(d.writes.is_empty() && d.removes.is_empty() && delta(&d).is_empty());
    assert_eq!(d.outcomes[&k("a")], Outcome::Interrupted);
}

/// An input a round-2 call needs, held back at load: its group is held.
#[test]
fn a_held_load_in_round_two_holds_its_group() {
    let mut r = Resolver::new(true, ks(&["a"]), ks(&[]), BTreeMap::new());
    first(&mut r, vec![("a", ret("o", &["X"]))]);
    answer(&mut r, &claimants(&[("X", &["b"])]), vec![]);
    r.plan();
    r.second(vec![Ran::Held]);
    let d = r.decide(&BTreeSet::new());
    assert!(d.writes.is_empty() && delta(&d).is_empty());
    assert_eq!(d.outcomes[&k("a")], Outcome::Held);
}

/// a@1 and b@1 produce X. `b` is deleted and `a` changes, its call failing:
/// X is not computed, and `b`, in its group, fails with it and keeps its
/// links.
#[test]
fn a_failing_key_keeps_a_deleted_key_of_its_group_owed() {
    let mut r = Resolver::new(
        true,
        ks(&["a"]),
        ks(&["b"]),
        stored(&[("a", &["X"]), ("b", &["X"])]),
    );
    first(&mut r, vec![("a", Ran::Failed)]);
    assert!(asked(&mut r).is_empty());
    assert!(r.plan().is_empty());
    let d = r.decide(&BTreeSet::new());
    assert!(d.writes.is_empty() && d.removes.is_empty() && delta(&d).is_empty());
    assert_eq!(d.outcomes[&k("a")], Outcome::Failed(Why::Call));
    assert_eq!(
        d.outcomes[&k("b")],
        Outcome::Failed(Why::Blocked {
            output: k("o"),
            key: k("X"),
            by: k("a")
        })
    );
}

/// A new key `c` returns X, which failing `a` fed, and Y; `e` returns Y and
/// Z: one group, nothing written; `c` names X, `e` names Y, both `a`.
#[test]
fn a_failing_key_fails_its_whole_group() {
    let stored = stored(&[("a", &["X"])]);
    let mut r = Resolver::new(true, ks(&["a", "c", "e"]), ks(&[]), stored);
    first(
        &mut r,
        vec![
            ("a", Ran::Failed),
            ("c", ret("o", &["X", "Y"])),
            ("e", ret("o", &["Y", "Z"])),
        ],
    );
    assert!(asked(&mut r).is_empty());
    assert!(r.plan().is_empty());
    let d = r.decide(&BTreeSet::new());
    assert!(d.writes.is_empty() && d.removes.is_empty() && delta(&d).is_empty());
    for (key, x) in [("c", "X"), ("e", "Y")] {
        assert_eq!(
            d.outcomes[&k(key)],
            Outcome::Failed(Why::Blocked {
                output: k("o"),
                key: k(x),
                by: k("a")
            })
        );
    }
}

/// A store refusing one output key refuses its group: `a` and `b` share
/// X, so Y is not written either; `c`, apart, is.
#[test]
fn a_refused_output_key_fails_its_group() {
    let mut r = Resolver::new(true, ks(&["a", "b", "c"]), ks(&[]), BTreeMap::new());
    first(
        &mut r,
        vec![
            ("a", ret("o", &["X"])),
            ("b", ret("o", &["X", "Y"])),
            ("c", ret("o", &["W"])),
        ],
    );
    answer(&mut r, &Claimants::new(), vec![]);
    r.plan();
    r.second(vec![ret("o", &["X", "Y"])]);
    let d = r.decide(&BTreeSet::new());
    assert_eq!(d.groups[&k("o")][&k("X")], d.groups[&k("o")][&k("Y")]);
    assert!(!d.groups[&k("o")].contains_key(&k("W")));
    let refused: BTreeSet<(Key, Key)> = [(k("o"), k("X")), (k("o"), k("Y"))].into_iter().collect();
    let d = r.decide(&refused);
    for key in ["a", "b"] {
        assert!(matches!(
            d.outcomes[&k(key)],
            Outcome::Failed(Why::Refused { .. })
        ));
    }
    assert_eq!(d.outcomes[&k("c")], Outcome::Ok);
    assert_eq!(d.writes, writes(&[("W", Source::First(k("c")))]));
    assert_eq!(delta(&d), links(&[("c", &["W"])]));
}

/// KEY-16: one value per call, `a` and `b` both producing S9: both fail,
/// naming S9 and both; `a`'s S1 is not written.
#[test]
fn one_value_per_call_fails_two_inputs_of_one_output_key() {
    let mut r = Resolver::new(false, ks(&["a", "b"]), ks(&[]), BTreeMap::new());
    first(
        &mut r,
        vec![("a", ret("o", &["S1", "S9"])), ("b", ret("o", &["S9"]))],
    );
    answer(&mut r, &Claimants::new(), vec![]);
    assert!(r.plan().is_empty());
    let d = r.decide(&BTreeSet::new());
    let why = Outcome::Failed(Why::Conflict {
        output: k("o"),
        key: k("S9"),
        inputs: vec![k("a"), k("b")],
    });
    assert_eq!(d.outcomes[&k("a")], why);
    assert_eq!(d.outcomes[&k("b")], why);
    assert!(d.writes.is_empty() && d.removes.is_empty() && delta(&d).is_empty());
}

/// One value per call, a key outside the batch already producing S9: the
/// batch's key fails; the other keeps S9.
#[test]
fn one_value_per_call_fails_the_batch_key_against_a_stored_one() {
    let mut r = Resolver::new(false, ks(&["b"]), ks(&[]), BTreeMap::new());
    first(&mut r, vec![("b", ret("o", &["S9"]))]);
    answer(&mut r, &claimants(&[("S9", &["a"])]), vec![]);
    assert!(r.plan().is_empty());
    let d = r.decide(&BTreeSet::new());
    assert!(matches!(
        d.outcomes[&k("b")],
        Outcome::Failed(Why::Conflict { .. })
    ));
    assert!(d.writes.is_empty() && delta(&d).is_empty());
}

/// A round-2 call that does not return the key it was made for removes it.
#[test]
fn a_second_round_call_not_returning_its_key_removes_it() {
    let mut r = Resolver::new(true, ks(&["a"]), ks(&[]), BTreeMap::new());
    first(&mut r, vec![("a", ret("o", &["X"]))]);
    answer(&mut r, &claimants(&[("X", &["b"])]), vec![]);
    r.plan();
    r.second(vec![ret("o", &[])]);
    let d = r.decide(&BTreeSet::new());
    assert_eq!(d.removes[&k("o")], ks(&["X"]));
    assert_eq!(d.outcomes[&k("a")], Outcome::Ok);
}

/// An output a call does not return is not changed by it: its key keeps
/// what it claimed there.
#[test]
fn an_output_not_returned_is_not_changed() {
    let before: BTreeMap<Owned, Lists> = [(
        owned("a"),
        [
            (owned("o"), vec![owned("X")]),
            (owned("p"), vec![owned("P")]),
        ]
        .into_iter()
        .collect(),
    )]
    .into_iter()
    .collect();
    let mut r = Resolver::new(true, ks(&["a"]), ks(&[]), before);
    first(&mut r, vec![("a", ret("o", &["Y"]))]);
    assert_eq!(
        asked(&mut r).keys().cloned().collect::<Vec<_>>(),
        vec![owned("o")]
    );
    answer(&mut r, &claimants(&[("X", &["a"])]), vec![]);
    r.plan();
    r.second(vec![]);
    let d = r.decide(&BTreeSet::new());
    assert_eq!(d.writes, writes(&[("Y", Source::First(k("a")))]));
    assert_eq!(d.removes[&k("o")], ks(&["X"]));
    let now: Lists = [
        (owned("o"), vec![owned("Y")]),
        (owned("p"), vec![owned("P")]),
    ]
    .into_iter()
    .collect();
    assert_eq!(delta(&d)[&owned("a")], now);
}

/// One value per call, a deleted key leaving X to two inputs outside the
/// batch (a redeploy took `dict` away after they both came to produce X):
/// no call can compute X, so the deleted key's group fails, naming X and
/// the two; nothing is written, and the deleted key keeps its links.
#[test]
fn one_value_per_call_with_every_input_outside_the_batch_fails_its_group() {
    let mut r = Resolver::new(false, ks(&[]), ks(&["a"]), stored(&[("a", &["X"])]));
    answer(&mut r, &claimants(&[("X", &["a", "b", "c"])]), vec![]);
    assert!(r.plan().is_empty());
    let d = r.decide(&BTreeSet::new());
    assert_eq!(
        d.outcomes[&k("a")],
        Outcome::Failed(Why::Conflict {
            output: k("o"),
            key: k("X"),
            inputs: vec![k("b"), k("c")],
        })
    );
    assert!(d.writes.is_empty() && d.removes.is_empty() && delta(&d).is_empty());
}

// -- moves and deletions pulled in --

/// A move: `new` returns X, which `old`, deleted, produced: the batch pulls
/// `old` in, X is computed from `new`, nothing is removed, and it commits.
#[test]
fn a_move_commits_at_once() {
    let mut r = Resolver::new(true, ks(&["new"]), ks(&[]), BTreeMap::new());
    first(&mut r, vec![("new", ret("o", &["X"]))]);
    answer(
        &mut r,
        &claimants(&[("X", &["old"])]),
        vec![("old", Outside::Deleted(one("o", &["X"])))],
    );
    assert!(r.plan().is_empty());
    let d = r.decide(&BTreeSet::new());
    assert!(d.by.is_empty() && d.removes.is_empty());
    assert_eq!(d.writes, writes(&[("X", Source::First(k("new")))]));
    assert_eq!(d.outcomes[&k("old")], Outcome::Removed);
}

/// `p_new` returns S2, which `p_old`, deleted, produced with S1, which `q`,
/// changed, also produces: the batch pulls `p_old` in, and through S1 `q`;
/// all three commit together, nothing removed.
#[test]
fn a_deletion_pulled_in_through_another_output_key_commits_with_its_add() {
    let stored_p = || -> Lists {
        [(owned("o"), vec![owned("S1"), owned("S2")])]
            .into_iter()
            .collect()
    };
    let mut r = Resolver::new(true, ks(&["p_new"]), ks(&[]), BTreeMap::new());
    first(&mut r, vec![("p_new", ret("o", &["S2"]))]);
    answer(
        &mut r,
        &claimants(&[("S2", &["p_old"])]),
        vec![("p_old", Outside::Deleted(stored_p()))],
    );
    answer(
        &mut r,
        &claimants(&[("S1", &["p_old", "q"])]),
        vec![("q", Outside::Changed(one("o", &["S1"])))],
    );
    first(&mut r, vec![("q", ret("o", &["S1"]))]);
    answer(&mut r, &Claimants::new(), vec![]);
    assert!(asked(&mut r).is_empty() && r.pending().is_empty());
    r.plan();
    let d = r.decide(&BTreeSet::new());
    assert!(d.by.is_empty() && d.removes.is_empty());
    assert_eq!(
        d.writes,
        writes(&[
            ("S1", Source::First(k("q"))),
            ("S2", Source::First(k("p_new")))
        ])
    );
    assert_eq!(d.outcomes[&k("p_old")], Outcome::Removed);
}

/// S5 moves from `c` to `d`. `c` alone, no longer returning it, removes S5
/// (readers wait for the run's end: STA-13). `d`, changed too, pulls `c` in
/// when it is met first: S5 is `d`'s, nothing removed.
#[test]
fn an_output_key_moving_between_inputs() {
    let mut r = Resolver::new(true, ks(&["c"]), ks(&[]), stored(&[("c", &["S5"])]));
    first(&mut r, vec![("c", ret("o", &[]))]);
    answer(&mut r, &claimants(&[]), vec![]);
    r.plan();
    assert_eq!(r.decide(&BTreeSet::new()).removes[&k("o")], ks(&["S5"]));

    let mut r = Resolver::new(true, ks(&["d"]), ks(&[]), BTreeMap::new());
    first(&mut r, vec![("d", ret("o", &["S5"]))]);
    answer(
        &mut r,
        &claimants(&[("S5", &["c"])]),
        vec![("c", Outside::Changed(one("o", &["S5"])))],
    );
    first(&mut r, vec![("c", ret("o", &[]))]);
    answer(&mut r, &Claimants::new(), vec![]);
    r.plan();
    let d = r.decide(&BTreeSet::new());
    assert!(d.by.is_empty() && d.removes.is_empty());
    assert_eq!(d.writes, writes(&[("S5", Source::First(k("d")))]));
    assert_eq!(d.outcomes[&k("c")], Outcome::Ok);
}

/// A failed group's keys whose records are not their own failures (blocked,
/// canceled, a conflict) name its cause, so a batch that meets one
/// brings the rest; a key's own failure (its call, a computation, a refusal)
/// names nothing: the stored links reunite such keys once one succeeds.
#[test]
fn a_key_failed_by_its_group_names_the_cause() {
    let both = || {
        let mut r = Resolver::new(true, ks(&["a", "b"]), ks(&[]), BTreeMap::new());
        first(
            &mut r,
            vec![("a", ret("o", &["X"])), ("b", ret("o", &["X", "Y"]))],
        );
        answer(&mut r, &Claimants::new(), vec![]);
        r.plan();
        r
    };
    let named = |d: &resolve::Decision| -> BTreeMap<Key, Key> { d.by.clone() };
    let mut r = both();
    r.second(vec![Ran::Failed]);
    let d = r.decide(&BTreeSet::new());
    assert!(matches!(
        d.outcomes[&k("b")],
        Outcome::Failed(Why::Computing { .. })
    ));
    assert!(named(&d).is_empty());
    let mut r = both();
    r.second(vec![ret("o", &["X", "Y"])]);
    let d = r.decide(&[(k("o"), k("Y"))].into_iter().collect());
    assert!(matches!(
        d.outcomes[&k("a")],
        Outcome::Failed(Why::Refused { .. })
    ));
    assert!(named(&d).is_empty());
    // Both fail on their own calls: neither names the other.
    let mut r = Resolver::new(
        true,
        ks(&["a", "b"]),
        ks(&[]),
        stored(&[("a", &["X"]), ("b", &["X"])]),
    );
    first(&mut r, vec![("a", Ran::Failed), ("b", Ran::Failed)]);
    let d = r.decide(&BTreeSet::new());
    assert!(named(&d).is_empty());
    // `b`'s own call fails, `a` is blocked by it: `a` names `b`.
    let mut r = Resolver::new(true, ks(&["a", "b"]), ks(&[]), stored(&[("b", &["X"])]));
    first(&mut r, vec![("a", ret("o", &["X"])), ("b", Ran::Failed)]);
    answer(&mut r, &Claimants::new(), vec![]);
    r.plan();
    let d = r.decide(&BTreeSet::new());
    assert_eq!(named(&d), [(k("a"), k("b"))].into_iter().collect());
    // The same, `b` taken as it is (`all`): it keeps no record, so the cause
    // is `a`, and nothing names it.
    let mut r = Resolver::new(true, ks(&["a", "b"]), ks(&[]), stored(&[("b", &["X"])]));
    r.unchanged([k("b")]);
    first(&mut r, vec![("a", ret("o", &["X"])), ("b", Ran::Failed)]);
    answer(&mut r, &Claimants::new(), vec![]);
    r.plan();
    assert!(named(&r.decide(&BTreeSet::new())).is_empty());
}

/// SRC-4 for a read outside the batch: `a` changes and returns X, which `b`
/// also claims. The batch reads `b` to compute X and finds it absent, though
/// upstream still lists it: the batch takes `b` in as a deletion for itself.
/// Committed, `b` is removed (the next run loads it again). Not committed,
/// `b` stays as it was: held, no record of its own, and no group's cause.
#[test]
fn a_key_a_read_missed_stays_as_it_was_when_its_group_does_not_commit() {
    let missed = || {
        let mut r = Resolver::new(
            true,
            ks(&["a"]),
            ks(&[]),
            stored(&[("a", &["X"]), ("b", &["X", "Z"])]),
        );
        first(&mut r, vec![("a", ret("o", &["X"]))]);
        let c = claimants(&[("X", &["a", "b"])]);
        answer(&mut r, &c, vec![]);
        r.plan();
        r.absent([k("b")]);
        assert_eq!(r.found_absent(), vec![k("b")]);
        answer(
            &mut r,
            &c,
            vec![("b", Outside::Deleted(one("o", &["X", "Z"])))],
        );
        assert!(r.plan().is_empty());
        r
    };
    let d = missed().decide(&BTreeSet::new());
    assert_eq!(d.outcomes[&k("b")], Outcome::Removed);
    assert_eq!(d.writes, writes(&[("X", Source::First(k("a")))]));
    // The store refuses X: `a` fails, `b` is held, and nothing names it.
    let d = missed().decide(&[(k("o"), k("X"))].into_iter().collect());
    assert!(matches!(
        d.outcomes[&k("a")],
        Outcome::Failed(Why::Refused { .. })
    ));
    assert_eq!(d.outcomes[&k("b")], Outcome::Held);
    assert!(d.by.is_empty());
}

/// The same for a key a key list takes as it is, served absent at load: it
/// comes as a deletion, named missed. `a` changes and returns X, which `b`
/// claims too; the store refuses X: `b` stays as it was.
#[test]
fn a_planned_key_served_absent_stays_as_it_was_when_its_group_does_not_commit() {
    let mut r = Resolver::new(
        true,
        ks(&["a"]),
        ks(&["b"]),
        stored(&[("a", &["X"]), ("b", &["X"])]),
    );
    r.absent([k("b")]);
    assert!(r.found_absent().is_empty());
    first(&mut r, vec![("a", ret("o", &["X"]))]);
    answer(&mut r, &claimants(&[("X", &["a", "b"])]), vec![]);
    r.plan();
    let d = r.decide(&[(k("o"), k("X"))].into_iter().collect());
    assert_eq!(d.outcomes[&k("b")], Outcome::Held);
    assert!(d.by.is_empty());
}
