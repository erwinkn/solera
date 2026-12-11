//! Links of a re-keyed per-key asset (`solera_tracking::links`,
//! docs/per-key-processing.md §17): input key -> the output keys it feeds,
//! committed as a core output, and the inverse beside it (output key -> the
//! input keys that feed it, for the output keys of two inputs or more),
//! written in the same commit. An output key of one input is found by one
//! pass over the links (`links::owners`).

use std::collections::BTreeMap;
use std::sync::Arc;

use object_store::memory::InMemory;
use object_store::path::Path;
use solera_index::{ChangeIndex, Query, Store, StoreOptions, WriteOptions};
use solera_tracking::commit::{Mode, Spec};
use solera_tracking::event::{Event, Part};
use solera_tracking::links::{self, Claimants, Delta, Lists, Records};
use solera_tracking::outcomes::{output_id, INVERSE, LINKS};
use solera_tracking::plan::OneIndex;
use solera_tracking::progress::Key;
use solera_tracking::{Id, Tracking};

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

fn k(s: &str) -> Key {
    s.as_bytes().into()
}

fn ks(v: &[&str]) -> Vec<Key> {
    v.iter().map(|s| k(s)).collect()
}

/// Input key -> (output name, its keys); an input with no outputs goes.
fn delta(by: &[(&str, &[(&str, &[&str])])]) -> Delta {
    by.iter()
        .map(|(i, lists)| {
            let lists: Lists = lists.iter().map(|(n, l)| (k(n), ks(l))).collect();
            (k(i), (!lists.is_empty()).then_some(lists))
        })
        .collect()
}

struct World {
    ix: ChangeIndex,
    t: Tracking,
    id: Id,
    inv: Id,
    n: u64,
}

impl World {
    fn new(rt: &tokio::runtime::Runtime) -> World {
        let store = Store::new(
            Arc::new(InMemory::new()),
            Path::from("t"),
            rt.handle().clone(),
            StoreOptions::default(),
        )
        .unwrap();
        World {
            ix: ChangeIndex::new(store, WriteOptions::default()),
            t: Tracking::new(),
            id: output_id(LINKS, b"edge"),
            inv: output_id(INVERSE, b"edge"),
            n: 0,
        }
    }

    fn out(&self, id: &Id) -> solera_tracking::Output {
        self.t.outputs.get(id).cloned().unwrap_or_default()
    }

    /// The owner a delta names for each output key its keys name, before or
    /// after, whose one input before is no key of the delta: as a batch's
    /// resolver names it.
    fn owners(&self, rt: &tokio::runtime::Runtime, delta: &Delta) -> links::Owners {
        let brute = self.brute(rt);
        let rec = self.record(rt);
        let mut touched: std::collections::BTreeSet<(String, String)> = Default::default();
        for (input, lists) in delta {
            let before = rec.get(&String::from_utf8(input.to_vec()).unwrap());
            for (n, l) in before.into_iter().flatten() {
                touched.extend(l.iter().map(|x| (n.clone(), x.clone())));
            }
            for (n, l) in lists.iter().flatten() {
                let n = String::from_utf8(n.to_vec()).unwrap();
                touched.extend(
                    l.iter()
                        .map(|x| (n.clone(), String::from_utf8(x.to_vec()).unwrap())),
                );
            }
        }
        let mut owners = links::Owners::new();
        for (n, x) in touched {
            let ins = brute.get(&k(&n)).and_then(|by| by.get(&k(&x)));
            if let Some([one]) = ins.map(|v| &v[..]) {
                if !delta.contains_key(one) {
                    owners.insert((k(&n), k(&x)), one.clone());
                }
            }
        }
        owners
    }

    /// Commits a batch's delta: the links, and the inverse with them.
    fn commit(&mut self, rt: &tokio::runtime::Runtime, delta: &Delta) -> bool {
        let owners = self.owners(rt, delta);
        let (out, iout) = (self.out(&self.id), self.out(&self.inv));
        self.n += 1;
        let (path, ipath) = (format!("l/{}", self.n), format!("i/{}", self.n));
        let ixs = OneIndex(&self.ix);
        let spec = |path| Spec {
            version: 0,
            time_ms: 0,
            producer: b"",
            path,
            mode: Mode::Patch,
            ends_full_run: false,
            collect: 0,
        };
        let records = Records {
            links: (&self.id, &out),
            inverse: (&self.inv, &iout),
        };
        let built = rt
            .block_on(links::commit(
                &ixs,
                records,
                &links::encode_delta(delta, &owners),
                spec(&path),
                spec(&ipath),
            ))
            .unwrap();
        let Some((l, i)) = built else { return false };
        let mut parts = vec![Part::OutputCommit(l.part)];
        parts.extend(i.map(|i| Part::OutputCommit(i.part)));
        self.t.apply(&Event::of(parts).encode()).unwrap();
        true
    }

    /// The inverse read whole: output name -> output key -> input keys.
    fn inverse(&self, rt: &tokio::runtime::Runtime) -> Claimants {
        let out = self.out(&self.inv);
        let page = rt
            .block_on(self.ix.scan(&out.layers, out.head, &Query::default()))
            .unwrap();
        let mut found = Claimants::new();
        for i in 0..page.run.len() {
            let solera_index::Version::Bytes(w) = page.run.new_version(page.run.rows(i).start)
            else {
                panic!("a version word")
            };
            let key = page.run.key(i);
            let at = key.iter().position(|b| *b == 0).unwrap();
            let ins = links::get_keys(&mut solera_tracking::codec::Dec::new(w)).unwrap();
            found
                .entry(key[..at].into())
                .or_default()
                .insert(key[at + 1..].into(), ins);
        }
        found
    }

    /// The claimants of `asked` by point lookups, as a batch reads them.
    fn backward(&self, rt: &tokio::runtime::Runtime, asked: &[(&str, &str)]) -> Claimants {
        let mut pairs: Vec<(Key, Key)> = asked.iter().map(|(n, x)| (k(n), k(x))).collect();
        pairs.sort();
        pairs.dedup();
        let out = self.out(&self.inv);
        let found = rt
            .block_on(links::backward(
                &OneIndex(&self.ix),
                &self.inv,
                &out,
                &links::encode_pairs(&pairs),
            ))
            .unwrap();
        links::decode_claimants(&found).unwrap()
    }

    /// What the inverse holds: the links read backwards, of the output keys
    /// with two inputs or more.
    fn several(&self, rt: &tokio::runtime::Runtime) -> Claimants {
        let mut b = self.brute(rt);
        for by in b.values_mut() {
            by.retain(|_, ins| ins.len() >= 2);
        }
        b.retain(|_, by| !by.is_empty());
        b
    }

    /// The one input of each of `asked` the links name, by one pass.
    fn pass(
        &self,
        rt: &tokio::runtime::Runtime,
        asked: &[(Key, Key)],
    ) -> BTreeMap<(Key, Key), Key> {
        let out = self.out(&self.id);
        rt.block_on(links::owners(&OneIndex(&self.ix), (&self.id, &out), asked))
            .unwrap()
    }

    /// The links read backwards by brute force.
    fn brute(&self, rt: &tokio::runtime::Runtime) -> Claimants {
        let mut brute = Claimants::new();
        for (input, lists) in self.record(rt) {
            for (name, keys) in lists {
                for x in keys {
                    let by = brute.entry(k(&name)).or_default();
                    by.entry(k(&x)).or_default().push(k(&input));
                }
            }
        }
        brute
    }

    /// The record as input key -> output name -> its keys, read whole.
    fn record(&self, rt: &tokio::runtime::Runtime) -> BTreeMap<String, Named> {
        let out = self.out(&self.id);
        let page = rt
            .block_on(self.ix.scan(&out.layers, out.head, &Query::default()))
            .unwrap();
        (0..page.run.len())
            .map(|i| {
                let solera_index::Version::Bytes(w) = page.run.new_version(page.run.rows(i).start)
                else {
                    panic!("a version word")
                };
                let lists = links::decode(w).unwrap();
                (
                    String::from_utf8(page.run.key(i).to_vec()).unwrap(),
                    lists
                        .iter()
                        .map(|(n, l)| {
                            let l = l
                                .iter()
                                .map(|k| String::from_utf8(k.to_vec()).unwrap())
                                .collect();
                            (String::from_utf8(n.to_vec()).unwrap(), l)
                        })
                        .collect(),
                )
            })
            .collect()
    }
}

type Named = BTreeMap<String, Vec<String>>;

fn named(v: &[(&str, &[&str])]) -> Named {
    v.iter()
        .map(|(n, l)| (n.to_string(), l.iter().map(|s| s.to_string()).collect()))
        .collect()
}

#[test]
fn a_move_rewrites_both_inputs_entries_and_the_inverse_follows() {
    let rt = runtime();
    let mut w = World::new(&rt);
    // a.csv feeds X and Y (out) and X (side); b.csv feeds Z.
    assert!(w.commit(
        &rt,
        &delta(&[
            ("a.csv", &[("out", &["X", "Y"]), ("side", &["X"])]),
            ("b.csv", &[("out", &["Z"])]),
        ]),
    ));
    let rec = w.record(&rt);
    assert_eq!(
        rec["a.csv"],
        named(&[("out", &["X", "Y"]), ("side", &["X"])])
    );
    assert_eq!(rec["b.csv"], named(&[("out", &["Z"])]));

    // X moves to old/a.csv (both outputs), Y is removed: a.csv feeds nothing.
    assert!(w.commit(
        &rt,
        &delta(&[
            ("a.csv", &[]),
            ("old/a.csv", &[("out", &["X"]), ("side", &["X"])]),
        ]),
    ));
    let rec = w.record(&rt);
    assert!(!rec.contains_key("a.csv"));
    assert_eq!(
        rec["old/a.csv"],
        named(&[("out", &["X"]), ("side", &["X"])])
    );
    assert_eq!(w.inverse(&rt), w.several(&rt));
    // One input each: none in the inverse; the pass over the links finds it.
    assert!(w.backward(&rt, &[("out", "X"), ("out", "Y")]).is_empty());
    let found = w.pass(&rt, &[(k("out"), k("X")), (k("out"), k("Y"))]);
    assert_eq!(found.len(), 1);
    assert_eq!(found[&(k("out"), k("X"))], k("old/a.csv"));

    // Writing what is recorded already, or removing what is not, changes nothing.
    assert!(!w.commit(&rt, &delta(&[("b.csv", &[("out", &["Z"])]), ("gone", &[])])));

    // Several inputs: S is claimed by two files; one goes, the other keeps it.
    assert!(w.commit(
        &rt,
        &delta(&[("r.csv", &[("out", &["S"])]), ("r.pdf", &[("out", &["S"])])])
    ));
    assert_eq!(
        w.backward(&rt, &[("out", "S")])[&k("out")][&k("S")],
        ks(&["r.csv", "r.pdf"])
    );
    assert!(w.commit(&rt, &delta(&[("r.pdf", &[])])));
    let rec = w.record(&rt);
    assert!(!rec.contains_key("r.pdf"));
    assert_eq!(rec["r.csv"], named(&[("out", &["S"])]));
    assert_eq!(w.inverse(&rt), w.several(&rt));
    // Back to one input: its entry goes.
    assert!(w.backward(&rt, &[("out", "S")]).is_empty());
    // A second input whose first is no key of the delta: the delta names it.
    assert!(w.commit(&rt, &delta(&[("r2.pdf", &[("out", &["S"])])])));
    assert_eq!(
        w.backward(&rt, &[("out", "S")])[&k("out")][&k("S")],
        ks(&["r.csv", "r2.pdf"])
    );
}

/// An owner a delta names must feed the output key: the commit refuses one
/// that does not.
#[test]
fn an_owner_that_does_not_feed_its_key_is_refused() {
    let rt = runtime();
    let mut w = World::new(&rt);
    assert!(w.commit(
        &rt,
        &delta(&[("a", &[("out", &["X"])]), ("b", &[("out", &["Y"])])])
    ));
    let (out, iout) = (w.out(&w.id), w.out(&w.inv));
    let mut owners = links::Owners::new();
    owners.insert((k("out"), k("X")), k("b"));
    let spec = |path| Spec {
        version: 0,
        time_ms: 0,
        producer: b"",
        path,
        mode: Mode::Patch,
        ends_full_run: false,
        collect: 0,
    };
    let err = rt
        .block_on(links::commit(
            &OneIndex(&w.ix),
            Records {
                links: (&w.id, &out),
                inverse: (&w.inv, &iout),
            },
            &links::encode_delta(&delta(&[("c", &[("out", &["X"])])]), &owners),
            spec("l/x"),
            spec("i/x"),
        ))
        .unwrap_err();
    assert!(err.to_string().contains("does not feed"), "{err}");
}

/// A redeploy that reorders the asset's outputs reads the links as written:
/// each list names its output.
#[test]
fn links_name_their_outputs_so_a_reorder_reads_them_as_written() {
    let rt = runtime();
    let mut w = World::new(&rt);
    assert!(w.commit(
        &rt,
        &delta(&[("a", &[("beta", &["B"]), ("alpha", &["A"])])])
    ));
    // Whatever order a deploy lists them in, each name finds its own keys.
    let mut asked = vec![
        (k("alpha"), k("A")),
        (k("beta"), k("B")),
        (k("alpha"), k("B")),
    ];
    asked.sort();
    let found = w.pass(&rt, &asked);
    for (name, key) in [("alpha", "A"), ("beta", "B")] {
        assert_eq!(found[&(k(name), k(key))], k("a"));
    }
    assert!(!found.contains_key(&(k("alpha"), k("B"))));
}

/// Random commits: the inverse, read whole or by point lookups, is the
/// links read backwards by brute force, of the output keys with two inputs
/// or more, after every commit; the pass finds every other's one input.
#[test]
fn the_inverse_follows_any_commits() {
    use rand::rngs::SmallRng;
    use rand::{Rng, SeedableRng};
    let rt = runtime();
    for seed in 0..40 {
        let mut rng = SmallRng::seed_from_u64(seed);
        let mut w = World::new(&rt);
        for _ in 0..12 {
            let mut d = Delta::new();
            for _ in 0..rng.random_range(1..6) {
                let input = k(&format!("i{}", rng.random_range(0..8)));
                let mut lists = Lists::new();
                for name in ["o", "p"] {
                    let mut keys: Vec<Key> = (0..rng.random_range(0..3))
                        .map(|_| k(&format!("X{}", rng.random_range(0..5))))
                        .collect();
                    keys.sort();
                    keys.dedup();
                    if !keys.is_empty() {
                        lists.insert(k(name), keys);
                    }
                }
                // An input key that feeds nothing keeps an empty entry, or goes.
                let entry = match lists.is_empty() && rng.random_bool(0.5) {
                    true => None,
                    false => Some(lists),
                };
                d.insert(input, entry);
            }
            w.commit(&rt, &d);
            let several = w.several(&rt);
            assert_eq!(w.inverse(&rt), several, "seed {seed}");
            let asked: Vec<(String, String)> = (0..5)
                .flat_map(|x| ["o", "p"].map(|n| (n.to_string(), format!("X{x}"))))
                .collect();
            let pairs: Vec<(&str, &str)> = asked.iter().map(|(n, x)| (&n[..], &x[..])).collect();
            assert_eq!(w.backward(&rt, &pairs), several, "seed {seed}");
            let mut lone: Vec<(Key, Key)> = vec![];
            let mut want = BTreeMap::new();
            for (n, by) in w.brute(&rt) {
                for (x, ins) in by {
                    if let [one] = &ins[..] {
                        lone.push((n.clone(), x.clone()));
                        want.insert((n.clone(), x), one.clone());
                    }
                }
            }
            lone.sort();
            assert_eq!(w.pass(&rt, &lone), want, "seed {seed}");
        }
    }
}

/// The pass over the links at the size of a real listing: `path<TAB>id`
/// lines in the file `SOLERA_REKEY_PATHS` names (bench/rekey). Run with
/// `--ignored --nocapture`; it prints how long finding 1,000 owners takes,
/// and one that is missing (a pass to the end).
#[test]
#[ignore]
fn the_pass_over_a_real_listing() {
    use rand::rngs::SmallRng;
    use rand::seq::SliceRandom;
    use rand::SeedableRng;
    let Ok(path) = std::env::var("SOLERA_REKEY_PATHS") else {
        return;
    };
    let rt = runtime();
    let mut w = World::new(&rt);
    let text = std::fs::read_to_string(path).unwrap();
    let mut d = Delta::new();
    let mut ids = vec![];
    for line in text.lines() {
        let (p, id) = line.split_once('\t').unwrap();
        d.insert(
            k(p),
            Some([(k("bet_params"), vec![k(id)])].into_iter().collect()),
        );
        ids.push(k(id));
    }
    let n = d.len();
    let t = std::time::Instant::now();
    assert!(w.commit(&rt, &d));
    let built = t.elapsed();
    let mut rng = SmallRng::seed_from_u64(1);
    ids.shuffle(&mut rng);
    for (what, extra) in [
        ("1,000 owners", None),
        ("1,000 owners and one missing", Some(k("~missing"))),
    ] {
        let mut wanted: Vec<(Key, Key)> = ids[..1000]
            .iter()
            .map(|i| (k("bet_params"), i.clone()))
            .collect();
        wanted.extend(extra.map(|x| (k("bet_params"), x)));
        wanted.sort();
        let t = std::time::Instant::now();
        let found = w.pass(&rt, &wanted);
        eprintln!(
            "{n} links (committed in {built:?}): {what}: {:?}, {} found",
            t.elapsed(),
            found.len()
        );
        assert_eq!(found.len(), 1000);
    }
}
