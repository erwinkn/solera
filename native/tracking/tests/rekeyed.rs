//! Re-keyed batches end to end on the core (docs/per-key-processing.md §17):
//! the planner's walk, the engine's rounds (`links::round`,
//! its own owed, current and deleted verdicts, the keys it brings along),
//! the resolver, the batch's progress, its failure records and its links,
//! committed and caught up as the engine does, over random histories.
//!
//! What `resolve.rs` checks on the resolver alone holds here on the whole:
//! after every batch the links and the output's rows are what the inputs'
//! versions the partition holds produce, and so are they once every owed
//! key is processed. Beside it:
//!
//! - calls fail (rejected, failed, transient), are held at load, or are
//!   interrupted by a cancel, in either round; the store refuses keys;
//! - a call may not return an output: its key keeps what it claimed there,
//!   so a key's claims are those of the last version that returned it;
//! - a failure record never names a cause whose record contradicts it: the
//!   cause has a record of its own, made by the same batch, whose message
//!   the dependent's carries;
//! - each record holds what the partition holds, and only an owed key has
//!   one (a failure gone moot goes);
//! - a key pulled in is owed, a claimant read where it stands is not;
//! - the inverse holds exactly the output keys with two inputs or more: a
//!   key's one input is found by a pass over the links, as when a move's
//!   add, in either order, finds the key it moved from;
//!
//! `REKEYED_SEEDS` sets how many histories run.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use object_store::memory::InMemory;
use object_store::path::Path;
use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};
use solera_index::{
    ChangeIndex, LayerRef, NewCommit, Query, Run, Store, StoreOptions, WriteOptions,
};
use solera_tracking::codec::Ver;
use solera_tracking::commit::{Mode as CommitMode, OutputCommit, Spec};
use solera_tracking::event::{Event, Part};
use solera_tracking::links::resolve::{self, Key as RKey, Outcome, Ran, Resolver, Source, Why};
use solera_tracking::links::{self, Known, Records};
use solera_tracking::outcomes::commit::{self as oc, Ctx};
use solera_tracking::outcomes::transition::{Counters, Kind, Reported, CANCELED};
use solera_tracking::outcomes::{output_id, Record, FAILURES, INVERSE, LINKS};
use solera_tracking::plan::{self, InputRequest, Mode, NoHold, OneIndex, Plan, Pulled, Request};
use solera_tracking::progress::{owed, Class, Conditions, EdgeOpen, Holding, InputReport, Key};
use solera_tracking::{Id, Tracking};

const EDGE: &str = "parse/files";
const INPUT: &str = "files";
const OUTPUTS: [&str; 2] = ["o", "p"];

fn key(s: &str) -> Key {
    s.as_bytes().into()
}

fn s(k: &[u8]) -> String {
    String::from_utf8(k.to_vec()).unwrap()
}

fn rk(s: &str) -> RKey {
    s.as_bytes().into()
}

fn trace(m: &str) {
    if std::env::var("REKEYED_TRACE").is_ok() {
        eprintln!("  {m}");
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

fn index(rt: &tokio::runtime::Runtime) -> ChangeIndex {
    let store = Store::new(
        Arc::new(InMemory::new()),
        Path::from("t"),
        rt.handle().clone(),
        StoreOptions {
            memory_bytes: 1 << 20,
            ..Default::default()
        },
    )
    .unwrap();
    ChangeIndex::new(
        store,
        WriteOptions {
            block_bytes: 64,
            ..Default::default()
        },
    )
}

/// What a call given one input key at one version returns: per output it
/// returns, the output keys it produces. An output it does not return is
/// not changed by it. A version names one content.
type Content = BTreeMap<String, BTreeSet<String>>;

/// Output -> key -> value.
type Rows = BTreeMap<String, BTreeMap<String, String>>;

/// Input key -> output -> its claims, none empty.
type Claims = BTreeMap<String, BTreeMap<String, BTreeSet<String>>>;

/// What a batch's keys came to, as the worker reports them.
#[derive(Clone)]
struct Report {
    kind: Kind,
    message: String,
}

struct World {
    rng: SmallRng,
    t: Tracking,
    seed: u64,
    several: bool,
    /// The upstream's states, one per commit, and their layers.
    states: Vec<BTreeMap<Key, Ver>>,
    layers: Vec<LayerRef>,
    contents: BTreeMap<(String, u64), Content>,
    /// The contents a move copied to another key.
    copied: BTreeSet<(String, u64)>,
    versions: u64,
    now: Arc<Conditions>,
    clock: f64,
    files: u64,
    /// What the store holds.
    rows: Rows,
    /// Each output's index, as the core keeps it: its keys at the batch that
    /// last wrote them, and its layers.
    outs: BTreeMap<String, (BTreeMap<Key, Ver>, Vec<LayerRef>)>,
    /// The version of each input key the partition holds, as the batches'
    /// outcomes say.
    held: BTreeMap<String, u64>,
    /// Each input key's standing claims: per output, those of the last
    /// version processed that returned it.
    claims: Claims,
    /// The walk's cursor, and whether it ended.
    after: Option<Key>,
    ended: bool,
    /// Keys held or interrupted in this run, which a later batch of it may
    /// not reach.
    unsure: BTreeSet<String>,
    /// Whether upstream changed during this run.
    moved: bool,
    stats: [usize; 6],
}

impl World {
    fn new(seed: u64, several: bool) -> World {
        let mut w = World {
            rng: SmallRng::seed_from_u64(seed),
            t: Tracking::new(),
            seed,
            several,
            states: vec![BTreeMap::new()],
            layers: vec![],
            contents: BTreeMap::new(),
            copied: BTreeSet::new(),
            versions: 0,
            now: Arc::new(Conditions {
                definition: b"d1".as_slice().into(),
                ..Default::default()
            }),
            clock: 1_000_000.0,
            files: 0,
            rows: Rows::new(),
            outs: BTreeMap::new(),
            held: BTreeMap::new(),
            claims: Claims::new(),
            after: None,
            ended: false,
            unsure: BTreeSet::new(),
            moved: false,
            stats: [0; 6],
        };
        w.apply(vec![Part::EdgeOpen(EdgeOpen {
            edge: key(EDGE),
            input: key(INPUT),
            keyed: true,
        })]);
        w
    }

    fn apply(&mut self, parts: Vec<Part>) {
        self.t.apply(&Event::of(parts).encode()).unwrap();
    }

    fn out(&self, id: &Id) -> solera_tracking::Output {
        self.t.outputs.get(id).cloned().unwrap_or_default()
    }

    fn head(&self) -> u64 {
        self.states.len() as u64 - 1
    }

    fn up(&self, k: &str) -> Option<u64> {
        match self.states.last().unwrap().get(k.as_bytes()) {
            Some(Ver::Int(v)) => Some(*v),
            _ => None,
        }
    }

    fn upstream_keys(&self) -> BTreeSet<String> {
        self.states.last().unwrap().keys().map(|k| s(k)).collect()
    }

    fn owed(&self) -> BTreeSet<String> {
        self.upstream_keys()
            .into_iter()
            .chain(self.held.keys().cloned())
            .filter(|k| self.up(k) != self.held.get(k).copied())
            .collect()
    }

    fn paths(&mut self) -> (String, String) {
        self.files += 1;
        (format!("f/{}", self.files), format!("d/{}", self.files))
    }

    fn ctx<'a>(&self, f: &'a str, d: &'a str) -> Ctx<'a> {
        Ctx {
            now: self.clock,
            counters: Counters {
                deploy: 1,
                forced: [0; 6],
            },
            retries: 2,
            time_ms: 0,
            producer: b"",
            failures_path: f,
            due_path: d,
        }
    }

    /// Upstream commits `changes` (absent: a deletion).
    async fn commit(&mut self, ix: &ChangeIndex, changes: BTreeMap<String, Option<u64>>) {
        trace(&format!("upstream {changes:?}"));
        let before = self.states.last().unwrap().clone();
        let mut after = before.clone();
        let c = self.head() + 1;
        let mut run = Run::new();
        for (k, v) in &changes {
            let old = before.get(k.as_bytes()).cloned().unwrap_or_default();
            let new = v.map_or(Ver::Absent, Ver::Int);
            if new == old {
                continue;
            }
            run.push_key(k.as_bytes());
            run.push_entry(c, new.as_version(), old.as_version());
            match v {
                Some(_) => after.insert(key(k), new),
                None => after.remove(k.as_bytes()),
            };
        }
        if run.is_empty() {
            return;
        }
        self.moved = true;
        let nc = NewCommit {
            commit: c,
            time_ms: 0,
            producer: b"",
            live_before: before.len() as u64,
            clear: false,
        };
        self.layers.push(
            ix.write_commit(&format!("{INPUT}/c{c}"), nc, &run)
                .await
                .unwrap(),
        );
        self.states.push(after);
        let part = Part::OutputCommit(OutputCommit {
            output: key(INPUT),
            life: self.t.life(INPUT.as_bytes()),
            layer: self.layers.last().unwrap().clone(),
            live: self.states.last().unwrap().len() as u64,
            ends_full_run: false,
        });
        self.apply(vec![part]);
    }

    /// What a new version of `k` returns. With one value per call, no two
    /// keys produce one output key (that is a conflict, which never settles),
    /// and every call returns every output: one that keeps what it claimed
    /// before could meet a copy of it moved away.
    /// An output's index takes a batch's writes and removals.
    async fn index_output(&mut self, ix: &ChangeIndex, o: &str, changes: BTreeMap<String, bool>) {
        self.files += 1;
        let n = self.files;
        let (before, mut layers) = self.outs.remove(o).unwrap_or_default();
        let mut after = before.clone();
        let c = self.t.outputs.get(o.as_bytes()).map_or(0, |x| x.head) + 1;
        let mut run = Run::new();
        for (x, wrote) in &changes {
            let old = before.get(x.as_bytes()).cloned().unwrap_or_default();
            let new = if *wrote { Ver::Int(n) } else { Ver::Absent };
            if old == new {
                continue;
            }
            run.push_key(x.as_bytes());
            run.push_entry(c, new.as_version(), old.as_version());
            match wrote {
                true => after.insert(key(x), new),
                false => after.remove(x.as_bytes()),
            };
        }
        if !run.is_empty() {
            let nc = NewCommit {
                commit: c,
                time_ms: 0,
                producer: b"",
                live_before: before.len() as u64,
                clear: false,
            };
            layers.push(
                ix.write_commit(&format!("{o}/c{c}"), nc, &run)
                    .await
                    .unwrap(),
            );
            let part = Part::OutputCommit(OutputCommit {
                output: key(o),
                life: self.t.life(o.as_bytes()),
                layer: layers.last().unwrap().clone(),
                live: after.len() as u64,
                ends_full_run: false,
            });
            self.apply(vec![part]);
        }
        self.outs.insert(o.to_string(), (after, layers));
    }

    /// Each output's record by name, as the round reads them.
    fn outputs(&self) -> BTreeMap<Key, (Id, solera_tracking::Output)> {
        OUTPUTS
            .iter()
            .map(|o| (key(o), (key(o), self.out(&key(o)))))
            .collect()
    }

    /// The inverse, read whole: (output, key) -> its input keys.
    async fn inverse(&self, ix: &ChangeIndex) -> BTreeMap<(String, String), Vec<String>> {
        let id = output_id(INVERSE, EDGE.as_bytes());
        let mut found = BTreeMap::new();
        let Some(out) = self.t.outputs.get(&id).filter(|o| o.live > 0) else {
            return found;
        };
        let page = ix
            .scan(&out.layers, out.head, &Query::default())
            .await
            .unwrap();
        for i in 0..page.run.len() {
            let solera_index::Version::Bytes(w) = page.run.new_version(page.run.rows(i).start)
            else {
                panic!("an inverse entry is a version word");
            };
            let k = page.run.key(i);
            let at = k.iter().position(|b| *b == 0).unwrap();
            let ins = links::get_keys(&mut solera_tracking::codec::Dec::new(w)).unwrap();
            found.insert(
                (s(&k[..at]), s(&k[at + 1..])),
                ins.iter().map(|i| s(i)).collect(),
            );
        }
        found
    }

    fn content(&mut self, k: &str) -> Content {
        let mut c = Content::new();
        for o in OUTPUTS {
            if self.several && !self.rng.random_bool(0.8) {
                continue; // not returned
            }
            let n = self.rng.random_range(0..=2);
            let ks = (0..n)
                .map(|_| match self.several {
                    true => format!("X{}", self.rng.random_range(0..5)),
                    false => format!("{k}.{}.{}", self.versions, self.rng.random_range(0..3)),
                })
                .collect();
            c.insert(o.to_string(), ks);
        }
        c
    }

    /// Upstream changes at random: keys change (perhaps what they produce),
    /// appear or go, or go back to the version the partition holds; or a
    /// file moves: a removal and an add producing what it produced.
    async fn mutate(&mut self, ix: &ChangeIndex) {
        let mut changes = BTreeMap::new();
        for _ in 0..self.rng.random_range(1..=3) {
            let k = format!("i{}", self.rng.random_range(0..8));
            if changes.contains_key(&k) {
                continue; // one change a key a commit
            }
            if self.owed().contains(&k) && self.rng.random_bool(0.25) {
                // Back to what it holds; with one value per call, not to a content a
                // move copied away: both would produce one output key, a conflict for good.
                let held = self.held.get(&k).copied();
                if self.several || held.is_none_or(|v| !self.copied.contains(&(k.clone(), v))) {
                    changes.insert(k.clone(), held);
                }
                continue;
            }
            match (self.up(&k), self.rng.random_range(0..5)) {
                (Some(v), 0) => {
                    // A move: the content goes with it to a key sorting before or after.
                    let to = format!("{}{k}", ["a/", "z/"][self.rng.random_range(0..2)]);
                    if self.up(&to).is_none() && !changes.contains_key(&to) {
                        changes.insert(k.clone(), None);
                        self.versions += 1;
                        let c = self.contents[&(k.clone(), v)].clone();
                        self.contents.insert((to.clone(), self.versions), c);
                        self.copied.insert((k.clone(), v));
                        changes.insert(to, Some(self.versions));
                    }
                }
                (Some(_), 1) => {
                    changes.insert(k, None);
                }
                _ => {
                    self.versions += 1;
                    let c = self.content(&k);
                    self.contents.insert((k.clone(), self.versions), c);
                    changes.insert(k, Some(self.versions));
                }
            }
        }
        self.commit(ix, changes).await;
    }

    /// The asset: given `inputs` at upstream's head, per output that one of
    /// them returns, each output key one of them produces, its value naming
    /// those that produce it, at their versions.
    fn call(&self, inputs: &[String]) -> Rows {
        let mut out = Rows::new();
        for i in inputs {
            let v = self.up(i).expect("an input called is upstream");
            for (o, xs) in &self.contents[&(i.clone(), v)] {
                let by = out.entry(o.clone()).or_default();
                for x in xs {
                    by.entry(x.clone())
                        .or_default()
                        .push_str(&format!("{i}@{v};"));
                }
            }
        }
        out
    }

    fn returned(rows: &Rows) -> resolve::Returned {
        resolve::returned(
            rows.iter()
                .map(|(o, by)| (rk(o), by.keys().map(|x| rk(x)).collect())),
        )
    }

    async fn catch_up(&mut self, ix: &ChangeIndex) {
        let v = self.t.outcome_view(EDGE.as_bytes()).unwrap();
        let (f, d) = self.paths();
        if let Some(parts) = oc::catch_up(&OneIndex(ix), &v, &self.now, &self.ctx(&f, &d))
            .await
            .unwrap()
        {
            self.apply(parts);
        }
    }

    /// The edge's failure records, read whole.
    async fn records(&self, ix: &ChangeIndex) -> BTreeMap<String, Record> {
        let fid = output_id(FAILURES, EDGE.as_bytes());
        let Some(out) = self.t.outputs.get(&fid).filter(|o| o.live > 0) else {
            return BTreeMap::new();
        };
        let page = ix
            .scan(&out.layers, out.head, &Query::default())
            .await
            .unwrap();
        let mut found = BTreeMap::new();
        for i in 0..page.run.len() {
            let solera_index::Version::Bytes(b) = page.run.new_version(page.run.rows(i).start)
            else {
                panic!("a record is a version word");
            };
            found.insert(s(page.run.key(i)), Record::decode(b).unwrap());
        }
        found
    }

    /// The links, read whole.
    async fn links(&self, ix: &ChangeIndex) -> Claims {
        let id = output_id(LINKS, EDGE.as_bytes());
        let Some(out) = self.t.outputs.get(&id).filter(|o| o.live > 0) else {
            return Claims::new();
        };
        let page = ix
            .scan(&out.layers, out.head, &Query::default())
            .await
            .unwrap();
        let mut found = Claims::new();
        for i in 0..page.run.len() {
            let solera_index::Version::Bytes(b) = page.run.new_version(page.run.rows(i).start)
            else {
                panic!("a links entry is a version word");
            };
            let lists = links::decode(b).unwrap();
            found.insert(
                s(page.run.key(i)),
                lists
                    .iter()
                    .map(|(o, ks)| (s(o), ks.iter().map(|x| s(x)).collect()))
                    .collect(),
            );
        }
        found
    }

    fn request(&self, after: Option<Key>, limit: usize, mode: Mode) -> Request {
        Request {
            mode,
            reset: false,
            after,
            limit,
            inputs: vec![InputRequest {
                edge: key(EDGE),
                conditions: self.now.clone(),
                own: None,
            }],
            logs: vec![],
        }
    }

    /// The next batch of the walk, from its cursor; None once it ended: a
    /// batch with no upper bound ends it.
    async fn plan_walk(&mut self, ix: &ChangeIndex, limit: usize) -> Option<Plan> {
        if self.ended {
            return None;
        }
        let view = self
            .t
            .view(&self.request(None, 1, Mode::Incremental))
            .unwrap();
        let p = plan::plan(
            &view,
            &self.request(self.after.clone(), limit, Mode::Incremental),
            &OneIndex(ix),
            &NoHold,
        )
        .await
        .unwrap();
        self.ended = p.range.hi.is_none();
        if p.inputs[0].keys.is_empty() && self.ended {
            return None;
        }
        self.after = p.range.hi.clone();
        Some(p)
    }

    /// One batch of `p`, the worker's and the engine's sides, then the
    /// truth: `failures` the chance a call fails, is held or interrupted.
    async fn batch(&mut self, ix: &ChangeIndex, mut p: Plan, failures: f64, refusals: f64) {
        let ixs = OneIndex(ix);
        self.catch_up(ix).await;
        let ip = p.inputs[0].clone();
        let changed: BTreeSet<RKey> = ip
            .keys
            .iter()
            .filter(|c| c.class != Class::Removed)
            .map(|c| RKey::from(&c.key[..]))
            .collect();
        let deleted: BTreeSet<RKey> = ip
            .keys
            .iter()
            .filter(|c| c.class == Class::Removed)
            .map(|c| RKey::from(&c.key[..]))
            .collect();
        for c in &ip.keys {
            let up = self.up(&s(&c.key));
            assert_eq!(
                c.version,
                up.map_or(Ver::Absent, Ver::Int),
                "seed {}: a planned key is at upstream's head",
                self.seed
            );
        }
        let lid = output_id(LINKS, EDGE.as_bytes());
        let iid = output_id(INVERSE, EDGE.as_bytes());
        let fid = output_id(FAILURES, EDGE.as_bytes());
        let (lout, fout) = (self.out(&lid), self.out(&fid));
        let keys: Vec<&[u8]> = ip.keys.iter().map(|c| &c.key[..]).collect();
        let known = Known::read(&ixs, (&lid, &lout), (&fid, &fout), &keys)
            .await
            .unwrap();
        let mut r = Resolver::new(self.several, changed.clone(), deleted, known.fed.clone());
        r.bring(known.bring.iter().map(|k| RKey::from(&k[..])));

        // Round 1, and the engine's rounds.
        let mut own: BTreeMap<String, Report> = BTreeMap::new();
        let mut held_keys: BTreeSet<String> = BTreeSet::new();
        let ran = |w: &mut World, k: &RKey, own: &mut BTreeMap<String, Report>| -> Ran {
            let ks = s(k);
            let roll = w.rng.random::<f64>();
            if roll < failures * 0.6 {
                let kinds = [Kind::Rejected, Kind::Failed, Kind::Transient];
                let kind = kinds[w.rng.random_range(0..3)];
                let v = w.up(&ks).unwrap();
                own.insert(
                    ks.clone(),
                    Report {
                        kind,
                        message: format!("{ks}@{v} {kind:?}"),
                    },
                );
                Ran::Failed
            } else if roll < failures * 0.8 {
                Ran::Held
            } else if roll < failures {
                Ran::Interrupted
            } else {
                Ran::Ok(World::returned(&w.call(&[ks])))
            }
        };
        let first: BTreeMap<RKey, Ran> = changed
            .iter()
            .map(|k| (k.clone(), ran(self, k, &mut own)))
            .collect();
        r.first(first);
        let mut pulled_blobs: Vec<Pulled> = vec![];
        let mut pulled_all: BTreeSet<Key> = BTreeSet::new();
        for _ in 0..100 {
            let asked = r.asked().to_vec();
            let brought = r.brought();
            if asked.is_empty() && brought.is_empty() {
                break;
            }
            let pairs = links::encode_pairs(&asked);
            let unnamed = links::encode_pairs(r.unnamed());
            let bkeys: Vec<Key> = brought.iter().map(|k| k[..].into()).collect();
            let absent: Vec<Key> = r.found_absent().iter().map(|k| k[..].into()).collect();
            let question = links::encode_question(&pairs, &unnamed, &bkeys, &absent);
            let outputs = self.outputs();
            let view = self
                .t
                .view(&self.request(None, 1, Mode::Incremental))
                .unwrap();
            let (lout, iout, fout) = (self.out(&lid), self.out(&iid), self.out(&fid));
            let round = links::round(
                &ixs,
                &view,
                &p,
                0,
                Records {
                    links: (&lid, &lout),
                    inverse: (&iid, &iout),
                },
                (&fid, &fout),
                &outputs,
                &question,
                &pulled_all,
            )
            .await
            .unwrap();
            assert!(
                round.broken.is_none(),
                "seed {}: {:?}",
                self.seed,
                round.broken
            );
            for (k, v) in &round.verdicts {
                let ks = s(k);
                let owes = self.up(&ks) != self.held.get(&ks).copied();
                match v {
                    resolve::Outside::Current => {
                        assert!(!owes, "seed {}: {ks} said current, yet owed", self.seed)
                    }
                    _ => assert!(owes, "seed {}: {ks} pulled in, yet not owed", self.seed),
                }
            }
            for c in &round.pulled.cands {
                pulled_all.insert(c.key.clone());
            }
            if !round.pulled.cands.is_empty() {
                pulled_blobs.push(round.pulled.clone());
            }
            let claimants = links::decode_claimants(&round.claimants).unwrap();
            // A key of one input comes from the pass over the links: the
            // inverse holds keys of two inputs or more.
            self.stats[5] += claimants
                .values()
                .flat_map(|by| by.values())
                .filter(|ins| ins.len() == 1)
                .count();
            r.answer(&claimants, round.verdicts.clone());
            let more: BTreeMap<RKey, Ran> = r
                .pending()
                .into_iter()
                .map(|k| {
                    let got = ran(self, &k, &mut own);
                    (k, got)
                })
                .collect();
            r.first(more);
        }
        assert!(
            r.asked().is_empty() && r.pending().is_empty(),
            "the pull settles"
        );
        self.stats[0] += pulled_all.len();
        let calls = r.plan().to_vec();
        let mut second_kind: BTreeMap<usize, Kind> = BTreeMap::new();
        let second: Vec<Ran> = calls
            .iter()
            .enumerate()
            .map(|(i, c)| {
                let roll = self.rng.random::<f64>();
                if roll < failures * 0.5 {
                    second_kind.insert(i, Kind::Failed);
                    Ran::Failed
                } else if roll < failures * 0.7 {
                    Ran::Held
                } else if roll < failures * 0.8 {
                    Ran::Interrupted
                } else {
                    let ins: Vec<String> = c.inputs.iter().map(|i| s(i)).collect();
                    Ran::Ok(World::returned(&self.call(&ins)))
                }
            })
            .collect();
        r.second(second);
        let mut d = r.decide(&BTreeSet::new());
        if refusals > 0.0 {
            let mut refused: BTreeSet<(RKey, RKey)> = BTreeSet::new();
            for (o, by) in &d.writes {
                for x in by.keys() {
                    if !self.rng.random_bool(refusals) {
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
            }
        }

        // The worker's report.
        let report_of = |k: &str, why: &Why, own: &BTreeMap<String, Report>| -> Report {
            match why {
                Why::Call => own[k].clone(),
                Why::Blocked { by, .. } => {
                    let by = s(by);
                    let cause = match &d.outcomes[&rk(&by)] {
                        Outcome::Failed(Why::Call) => own[&by].clone(),
                        _ => Report {
                            kind: Kind::Failed,
                            message: format!("{by} conflict"),
                        },
                    };
                    Report {
                        kind: cause.kind,
                        message: format!("computed with {by}: {}", cause.message),
                    }
                }
                Why::Conflict { .. } => Report {
                    kind: Kind::Failed,
                    message: "conflict".into(),
                },
                Why::Computing { call, .. } => Report {
                    kind: second_kind.get(call).copied().unwrap_or(Kind::Failed),
                    message: format!("computing {call}"),
                },
                Why::Refused { .. } => Report {
                    kind: Kind::Failed,
                    message: "refused".into(),
                },
            }
        };
        let mut reported: Vec<(Key, Reported)> = vec![];
        let mut report = InputReport::default();
        for (k, o) in &d.outcomes {
            let ks = s(k);
            let rep = match o {
                Outcome::Ok | Outcome::Removed => continue,
                Outcome::Held => {
                    report.held.push(key(&ks));
                    held_keys.insert(ks);
                    continue;
                }
                Outcome::Interrupted => {
                    held_keys.insert(ks.clone());
                    Report {
                        kind: Kind::Canceled,
                        message: "canceled".into(),
                    }
                }
                Outcome::Failed(why) => report_of(&ks, why, &own),
            };
            report.failed.push(key(&ks));
            reported.push((
                key(&ks),
                Reported {
                    kind: rep.kind,
                    message: rep.message.into_bytes().into(),
                    retry_after: None,
                    retry_for: (rep.kind == Kind::Transient).then_some(3600.0),
                    // The group's cause key, whatever made the group not commit.
                    by: d.by.get(k).map(|b| key(&s(b))),
                },
            ));
        }

        // The engine commits: the plan amended with the keys pulled in, its
        // progress, its failure records, its links.
        for b in &pulled_blobs {
            p.amend(0, b).unwrap();
        }
        // A group that did not commit is processed together, whichever of its
        // keys a batch meets: with a key whose record names a cause, the
        // batch takes that cause, and every key whose record names it.
        {
            let records = self.records(ix).await;
            let taken: BTreeSet<String> = p.inputs[0].keys.iter().map(|c| s(&c.key)).collect();
            let owes = |k: &String| self.up(k) != self.held.get(k).copied();
            for k in &taken {
                let Some(rec) = records.get(k) else { continue };
                let cause = rec.by.as_ref().map(|b| s(b)).unwrap_or_else(|| k.clone());
                let group = records
                    .iter()
                    .filter(|(m, r)| **m == cause || r.by.as_ref().is_some_and(|b| s(b) == cause))
                    .map(|(m, _)| m);
                for m in group {
                    assert!(
                        taken.contains(m) || !owes(m),
                        "seed {}: a batch takes {k} of {cause}'s group, not {m}",
                        self.seed
                    );
                }
            }
        }
        self.catch_up(ix).await;
        let mut ops = match self.t.progress_ops(&p, &[report.clone()], b"", None) {
            Ok(ops) => ops,
            Err(e) => panic!("seed {}: progress_ops refused: {e}", self.seed),
        };
        let v = self.t.outcome_view(EDGE.as_bytes()).unwrap();
        let (f, dp) = self.paths();
        let parts = oc::commit(
            &ixs,
            &v,
            &p,
            0,
            &reported,
            &[],
            &self.now,
            &self.ctx(&f, &dp),
            &mut ops,
        )
        .await
        .unwrap_or_else(|e| panic!("seed {}: the outcomes are refused: {e}", self.seed));
        self.files += 1;
        let (lp, ip_) = (format!("l/{}", self.files), format!("i/{}", self.files));
        let spec = |path| Spec {
            version: 0,
            time_ms: 0,
            producer: b"",
            path,
            mode: CommitMode::Patch,
            ends_full_run: false,
            collect: 0,
        };
        let (lout, iout) = (self.out(&lid), self.out(&iid));
        let built = links::commit(
            &ixs,
            Records {
                links: (&lid, &lout),
                inverse: (&iid, &iout),
            },
            &d.links,
            spec(&lp),
            spec(&ip_),
        )
        .await
        .unwrap();
        let mut all = vec![];
        if let Some((l, i)) = built {
            all.push(Part::OutputCommit(l.part));
            all.extend(i.map(|i| Part::OutputCommit(i.part)));
        }
        all.extend(ops.parts.clone());
        all.extend(parts);
        if let Err(e) = self.t.apply(&Event::of(all).encode()) {
            panic!("seed {}: the batch's event is refused: {e}", self.seed);
        }

        trace(&format!(
            "batch {:?}: keys {:?} pulled {:?} outcomes {:?} writes {:?} removes {:?} held back {:?}",
            p.range,
            ip.keys.iter().map(|c| s(&c.key)).collect::<Vec<_>>(),
            pulled_all.iter().map(|k| s(k)).collect::<Vec<_>>(),
            d.outcomes.iter().map(|(k, o)| (s(k), o)).collect::<Vec<_>>(),
            d.writes.iter().map(|(o, by)| (s(o), by.keys().map(|x| s(x)).collect::<Vec<_>>())).collect::<Vec<_>>(),
            d.removes.iter().map(|(o, by)| (s(o), by.iter().map(|x| s(x)).collect::<Vec<_>>())).collect::<Vec<_>>(),
            ops.held_back[0].iter().map(|k| s(k)).collect::<Vec<_>>(),
        ));
        // The store, and the truth.
        let removed_now: Vec<(String, String)> = d
            .removes
            .iter()
            .flat_map(|(o, xs)| xs.iter().map(move |x| (s(o), s(x))))
            .collect();
        for (o, by) in &d.writes {
            for (x, src) in by {
                let ins: Vec<String> = match src {
                    Source::First(i) => vec![s(i)],
                    Source::Second(c) => calls[*c].inputs.iter().map(|i| s(i)).collect(),
                };
                let v = self.call(&ins)[&s(o)][&s(x)].clone();
                self.rows.entry(s(o)).or_default().insert(s(x), v);
            }
        }
        for (o, x) in &removed_now {
            self.rows.entry(o.clone()).or_default().remove(x);
        }
        self.rows.retain(|_, by| !by.is_empty());
        for o in OUTPUTS {
            let mut changes: BTreeMap<String, bool> = BTreeMap::new();
            for x in d.writes.get(&rk(o)).into_iter().flat_map(|by| by.keys()) {
                changes.insert(s(x), true);
            }
            for x in d.removes.get(&rk(o)).into_iter().flatten() {
                changes.insert(s(x), false);
            }
            if !changes.is_empty() {
                self.index_output(ix, o, changes).await;
            }
        }
        let held_back = &ops.held_back[0];
        for (k, o) in &d.outcomes {
            let ks = s(k);
            if held_back.contains(&key(&ks)) {
                continue;
            }
            match o {
                Outcome::Ok => {
                    let v = self.up(&ks).unwrap();
                    self.held.insert(ks.clone(), v);
                    let c = self.contents[&(ks.clone(), v)].clone();
                    let standing = self.claims.entry(ks.clone()).or_default();
                    for (o, xs) in c {
                        if xs.is_empty() {
                            standing.remove(&o);
                        } else {
                            standing.insert(o, xs);
                        }
                    }
                }
                Outcome::Removed => {
                    self.held.remove(&ks);
                    self.claims.remove(&ks);
                }
                _ => {}
            }
        }
        self.unsure.extend(held_keys);
        self.stats[1] += 1;
        self.stats[2] += d
            .outcomes
            .values()
            .filter(|o| matches!(o, Outcome::Failed(_)))
            .count();
    }

    /// The partition as the batches left it.
    async fn check(&mut self, ix: &ChangeIndex) {
        let seed = self.seed;
        self.catch_up(ix).await;
        // The links are each key's standing claims, and the inverse holds the
        // output keys two or more of them claim.
        assert_eq!(self.links(ix).await, self.claims, "seed {seed}: links");
        let mut several: BTreeMap<(String, String), Vec<String>> = BTreeMap::new();
        for (i, by) in &self.claims {
            for (o, xs) in by {
                for x in xs {
                    several
                        .entry((o.clone(), x.clone()))
                        .or_default()
                        .push(i.clone());
                }
            }
        }
        several.retain(|_, ins| ins.len() >= 2);
        assert_eq!(self.inverse(ix).await, several, "seed {seed}: inverse");
        // The output's index holds what the store does.
        for o in OUTPUTS {
            let held: BTreeSet<String> = self
                .outs
                .get(o)
                .map(|(st, _)| st.keys().map(|k| s(k)).collect())
                .unwrap_or_default();
            let rows: BTreeSet<String> = self
                .rows
                .get(o)
                .map(|by| by.keys().cloned().collect())
                .unwrap_or_default();
            assert_eq!(held, rows, "seed {seed}: {o}'s index");
        }
        // An output key exists exactly where some input key claims it; its
        // value is its claimants' at the versions held, where each returns
        // its output (one that does not keeps what it produced before).
        let mut claimants: BTreeMap<(String, String), Vec<String>> = BTreeMap::new();
        for (i, by) in &self.claims {
            for (o, xs) in by {
                for x in xs {
                    claimants
                        .entry((o.clone(), x.clone()))
                        .or_default()
                        .push(i.clone());
                }
            }
        }
        let present: BTreeSet<(String, String)> = self
            .rows
            .iter()
            .flat_map(|(o, by)| by.keys().map(move |x| (o.clone(), x.clone())))
            .collect();
        assert_eq!(
            present,
            claimants.keys().cloned().collect(),
            "seed {seed}: output keys"
        );
        for ((o, x), ins) in &claimants {
            let returns = |i: &String| {
                let v = self.held[i];
                self.contents[&(i.clone(), v)].contains_key(o)
            };
            if !ins.iter().all(returns) {
                continue;
            }
            let want: String = ins
                .iter()
                .map(|i| format!("{i}@{};", self.held[i]))
                .collect();
            assert_eq!(self.rows[o][x], want, "seed {seed}: {o}/{x}");
        }
        // The records.
        let records = self.records(ix).await;
        for (k, rec) in &records {
            let up = self.up(k);
            let held = self.held.get(k).copied();
            assert!(up != held, "seed {seed}: {k} has a record, yet is not owed");
            let holds = match rec
                .held
                .holding(&self.t.per_key[EDGE.as_bytes()].conds)
                .unwrap()
            {
                Holding::Version(Ver::Int(v), _) => Some(v),
                Holding::Absent => None,
                h => panic!("seed {seed}: {k} holds {h:?}"),
            };
            assert_eq!(
                holds, held,
                "seed {seed}: {k}'s record holds what the partition holds"
            );
            if let Some(by) = &rec.by {
                let by = s(by);
                let Some(cause) = records.get(&by) else {
                    panic!("seed {seed}: {k}'s record names {by}, which has none");
                };
                assert!(
                    cause.by.is_none(),
                    "seed {seed}: {k}'s cause {by} names a cause of its own"
                );
                assert_eq!(
                    (cause.at, cause.stored.last),
                    (rec.at, rec.stored.last),
                    "seed {seed}: {k}'s record and its cause {by}'s were made apart"
                );
                let theirs = String::from_utf8_lossy(&cause.stored.message).into_owned();
                let mine = String::from_utf8_lossy(&rec.stored.message).into_owned();
                // A key blocked by its cause says the cause's failure; one that
                // failed on its own call says its own.
                assert!(
                    !mine.starts_with("computed with") || mine.contains(&theirs),
                    "seed {seed}: {k} says {mine:?}, its cause {by} says {theirs:?}"
                );
            }
        }
        self.stats[3] += records.values().filter(|r| r.by.is_some()).count();
        self.stats[4] += records
            .values()
            .filter(|r| r.stored.outcome == CANCELED)
            .count();
    }

    /// One run, as the engine runs one: a walk from the first key to the
    /// last, batches of `limit`.
    async fn run(
        &mut self,
        ix: &ChangeIndex,
        limit: usize,
        failures: f64,
        refusals: f64,
        mutate: f64,
    ) {
        self.unsure.clear();
        self.moved = false;
        (self.after, self.ended) = (None, false);
        for _ in 0..200 {
            self.catch_up(ix).await;
            let Some(p) = self.plan_walk(ix, limit).await else {
                break;
            };
            self.batch(ix, p, failures, refusals).await;
            self.check(ix).await;
            if self.rng.random_bool(mutate) {
                self.mutate(ix).await;
            }
        }
        assert!(self.ended, "seed {}: a walk that never ends", self.seed);
        // A run over an upstream that did not move leaves owed only the keys
        // failing, or held or interrupted in it.
        if !self.moved {
            self.catch_up(ix).await;
            let records = self.records(ix).await;
            for k in self.owed() {
                assert!(
                    records.contains_key(&k) || self.unsure.contains(&k),
                    "seed {}: {k} owed after its run, neither failing nor held",
                    self.seed
                );
            }
        }
    }

    /// Every owed key processed, failing or not: key lists of the owed keys,
    /// no call failing, until nothing is owed.
    async fn settle(&mut self, ix: &ChangeIndex) {
        for _ in 0..100 {
            self.catch_up(ix).await;
            let owed: Vec<Key> = self.owed().iter().map(|k| key(k)).collect();
            if owed.is_empty() {
                return;
            }
            trace(&format!("settle {:?}", self.owed()));
            let view = self
                .t
                .view(&self.request(None, 1, Mode::Incremental))
                .unwrap();
            let req = self.request(None, owed.len(), Mode::Keys(owed));
            let p = plan::plan(&view, &req, &OneIndex(ix), &NoHold)
                .await
                .unwrap();
            self.batch(ix, p, 0.0, 0.0).await;
            self.check(ix).await;
        }
        panic!(
            "seed {}: owed keys never settle: {:?}",
            self.seed,
            self.owed()
        );
    }
}

async fn history(
    seed: u64,
    ix: &ChangeIndex,
    several: bool,
    failures: f64,
    refusals: f64,
) -> [usize; 6] {
    let mut w = World::new(seed, several);
    w.mutate(ix).await;
    for _ in 0..w.rng.random_range(2..8) {
        let limit = w.rng.random_range(1..=4);
        let mutate = if w.rng.random_bool(0.5) { 0.0 } else { 0.3 };
        w.run(ix, limit, failures, refusals, mutate).await;
        for _ in 0..w.rng.random_range(1..3) {
            w.mutate(ix).await;
        }
    }
    w.settle(ix).await;
    // Every key processed at upstream's head.
    assert!(w.owed().is_empty(), "seed {seed}");
    w.stats
}

fn seeds() -> std::ops::Range<u64> {
    if let Some(one) = std::env::var("REKEYED_ONLY")
        .ok()
        .and_then(|s| s.parse().ok())
    {
        return one..one + 1;
    }
    0..std::env::var("REKEYED_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1000)
}

#[test]
fn random_histories_of_a_re_keyed_edge() {
    let rt = runtime();
    let mut total = [0usize; 6];
    let several_all = std::env::var("REKEYED_ONLY").is_ok();
    for seed in seeds() {
        let ix = index(&rt);
        let several = seed % 4 != 0;
        let stats = rt.block_on(history(seed, &ix, several, 0.25, 0.1));
        for (t, s) in total.iter_mut().zip(stats) {
            *t += s;
        }
    }
    // [pulled, batches, failed keys, records naming a cause, canceled records, owners by the pass]
    eprintln!("re-keyed histories: {total:?}");
    if several_all {
        return;
    }
    assert!(total[0] > 50, "keys are pulled in: {total:?}");
    assert!(total[3] > 20, "failures name their cause: {total:?}");
    assert!(total[4] > 5, "keys are canceled: {total:?}");
    assert!(
        total[5] > 20,
        "keys of one input are found by the pass: {total:?}"
    );
}

#[test]
fn random_histories_with_no_failure() {
    let rt = runtime();
    for seed in seeds() {
        let ix = index(&rt);
        rt.block_on(history(10_000 + seed, &ix, true, 0.0, 0.0));
    }
}

/// The links name an input key that neither the partition nor upstream
/// holds: the engine's state contradicts itself, and the round says so,
/// naming the edge and both keys, rather than reading the key as deleted.
#[test]
fn a_claimant_neither_side_holds_is_the_engines_error() {
    let rt = runtime();
    let ix = index(&rt);
    rt.block_on(async {
        let mut w = World::new(0, true);
        w.contents.insert(
            ("a".into(), 1),
            [("o".to_string(), ["X".to_string()].into())].into(),
        );
        w.commit(&ix, [("a".to_string(), Some(1))].into()).await;
        // The links say `ghost` produces X; nothing else knows it.
        let lid = output_id(LINKS, EDGE.as_bytes());
        let iid = output_id(INVERSE, EDGE.as_bytes());
        let (lout, iout) = (
            w.t.outputs.get(&lid).cloned().unwrap_or_default(),
            w.t.outputs.get(&iid).cloned().unwrap_or_default(),
        );
        let mut delta = links::Delta::new();
        delta.insert(key("a"), Some([(key("o"), vec![key("X")])].into()));
        delta.insert(key("ghost"), Some([(key("o"), vec![key("X")])].into()));
        let spec = |path| Spec {
            version: 0,
            time_ms: 0,
            producer: b"",
            path,
            mode: CommitMode::Patch,
            ends_full_run: false,
            collect: 0,
        };
        let (l, i) = links::commit(
            &OneIndex(&ix),
            Records {
                links: (&lid, &lout),
                inverse: (&iid, &iout),
            },
            &links::encode_delta(&delta, &links::Owners::new()),
            spec("l/ghost"),
            spec("i/ghost"),
        )
        .await
        .unwrap()
        .unwrap();
        w.apply(vec![
            Part::OutputCommit(l.part),
            Part::OutputCommit(i.unwrap().part),
        ]);
        let p = w.plan_walk(&ix, 10).await.unwrap();
        let view = w.t.view(&w.request(None, 1, Mode::Incremental)).unwrap();
        let fid = output_id(FAILURES, EDGE.as_bytes());
        let get = |id: &Id| w.t.outputs.get(id).cloned().unwrap_or_default();
        let (lout, iout, fout) = (get(&lid), get(&iid), get(&fid));
        let pairs = links::encode_pairs(&[(key("o"), key("X"))]);
        let question = links::encode_question(&pairs, &pairs, &[], &[]);
        let outputs = w.outputs();
        let round = links::round(
            &OneIndex(&ix),
            &view,
            &p,
            0,
            Records {
                links: (&lid, &lout),
                inverse: (&iid, &iout),
            },
            (&fid, &fout),
            &outputs,
            &question,
            &BTreeSet::new(),
        )
        .await
        .unwrap();
        let broken = round.broken.expect("the engine says its state is broken");
        for word in [EDGE, "ghost", "X"] {
            assert!(broken.contains(word), "{broken}");
        }
        assert!(round.verdicts.is_empty());
    });
}

#[allow(dead_code)]
fn unused(_: Holding) -> bool {
    owed(&Holding::Absent, &Holding::Absent)
}
