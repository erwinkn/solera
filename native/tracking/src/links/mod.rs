//! Re-keyed outputs (docs/per-key-processing.md §17): a per-key asset whose
//! output is keyed otherwise than its input (input keyed by path, output by
//! file id) records which input keys each output key came from.
//!
//! Two records the core keeps beside its outcome records, written in one
//! commit, so they never disagree:
//!
//! - **The links** (\0l + edge): one entry per input key the partition
//!   holds (a batch processed it, and it was not deleted since), its version
//!   word the output keys it feeds, by output name: empty for one that feeds
//!   only outputs keyed like the input. So the links' keys are the input keys
//!   the partition holds, which the planner reads where an asset keyed like
//!   its input reads its own output.
//! - **The inverse** (\0i + edge): the links read backwards, one entry per
//!   output key that two input keys or more feed, keyed by the output's
//!   name, a NUL, then the output key, its version word the input keys that
//!   feed it ([`put_keys`]). A batch reads it by point lookups, for the
//!   output keys it touches only ([`backward`]). An output key of one input
//!   has no entry: a batch key whose links name it is that input, and one
//!   outside the batch is found by a pass over the links ([`owners`]), for
//!   the keys the output's index holds (a move), every such key at once.
//!
//! A links value is, for each output the input key feeds, in name order, the
//! output's name (`varint(len)`, bytes) then its list: `varint(n)` and the
//! `n` keys, sorted, each `varint(shared)`, `varint(len - shared)`, the bytes
//! after the prefix it shares with the list's previous key; or `n = 0`
//! (`SAME`) for a list equal to the previous output's. An output keyed by its
//! name, not its place, means nothing a redeploy reorders is read otherwise.
//! [`resolve`] decides what a batch does with them.

pub mod resolve;

use std::collections::BTreeMap;

use solera_index::{Query, Version};

use crate::codec::{Dec, Enc};
use crate::commit::{build_replacing, Built, Change, Changes, Mode, Spec};
use crate::error::{format, invalid, Result};
use crate::plan::Indexes;
use crate::progress::Key;
use crate::state::{Id, Output};

/// A list equal to the previous output's list.
pub const SAME: u64 = 0;

/// One input key's links: per output name, the output keys it feeds, sorted
/// and never empty.
pub type Lists = BTreeMap<Key, Vec<Key>>;

/// The place of `k` among `keys` (sorted), if it is one.
fn keys_find(keys: &Strs, k: &[u8]) -> Option<usize> {
    let (mut lo, mut hi) = (0, keys.len());
    while lo < hi {
        let mid = (lo + hi) / 2;
        match keys.get(mid).cmp(k) {
            std::cmp::Ordering::Less => lo = mid + 1,
            std::cmp::Ordering::Greater => hi = mid,
            std::cmp::Ordering::Equal => return Some(mid),
        }
    }
    None
}

/// `keys` (sorted) as `varint(n)` then each key prefix-shared with the one
/// before.
pub fn put_keys<K: AsRef<[u8]>>(e: &mut Enc, keys: &[K]) {
    e.uv(keys.len() as u64);
    put_shared(e, keys);
}

fn put_shared<K: AsRef<[u8]>>(e: &mut Enc, keys: &[K]) {
    let mut prev: &[u8] = &[];
    for k in keys {
        let k = k.as_ref();
        let shared = prev
            .iter()
            .zip(k.iter())
            .take_while(|(a, b)| a == b)
            .count();
        e.uv(shared as u64);
        e.bytes(&k[shared..]);
        prev = k;
    }
}

/// A list `put_keys` wrote.
pub fn get_keys(d: &mut Dec<'_>) -> Result<Vec<Key>> {
    let n = d.count()?;
    get_shared(d, n)
}

fn get_shared(d: &mut Dec<'_>, n: usize) -> Result<Vec<Key>> {
    let mut list: Vec<Key> = Vec::with_capacity(n);
    let mut prev: Vec<u8> = vec![];
    for _ in 0..n {
        let shared = d.uv()? as usize;
        let rest = d.bytes()?;
        if shared > prev.len() {
            return format("links: a key shares more than the previous key holds");
        }
        prev.truncate(shared);
        prev.extend_from_slice(rest);
        list.push(prev.as_slice().into());
    }
    Ok(list)
}

pub fn encode(lists: &Lists) -> Vec<u8> {
    let mut e = Enc::new();
    put_lists(
        &mut e,
        lists.iter().map(|(name, list)| (&name[..], &list[..])),
    );
    e.buf
}

/// A links value of `lists`, (output name, its keys), in name order.
pub fn put_lists<'a, K: AsRef<[u8]> + 'a>(
    e: &mut Enc,
    lists: impl IntoIterator<Item = (&'a [u8], &'a [K])>,
) {
    let mut prev: Option<&[K]> = None;
    for (name, list) in lists {
        e.bytes(name);
        let same = prev.is_some_and(|p| {
            p.len() == list.len() && p.iter().zip(list).all(|(a, b)| a.as_ref() == b.as_ref())
        });
        if same {
            e.uv(SAME);
        } else {
            put_keys(e, list);
        }
        prev = Some(list);
    }
}

pub fn decode(b: &[u8]) -> Result<Lists> {
    let mut d = Dec::new(b);
    let mut lists = Lists::new();
    let mut prev: Option<Vec<Key>> = None;
    while !d.done() {
        let name: Key = d.bytes()?.into();
        let n = d.count()?;
        let list = if n as u64 == SAME {
            match &prev {
                Some(p) => p.clone(),
                None => return format("links: the first list cannot repeat a previous one"),
            }
        } else {
            get_shared(&mut d, n)?
        };
        prev = Some(list.clone());
        if lists.insert(name, list).is_some() {
            return format("links: an output named twice");
        }
    }
    Ok(lists)
}

fn word<'a>(v: Version<'a>) -> Result<&'a [u8]> {
    match v {
        Version::Bytes(b) => Ok(b),
        _ => format("links: an entry that is not a version word"),
    }
}

/// The links of `keys` (sorted, distinct) at the record's head: those that
/// feed anything.
pub async fn forward(
    ixs: &dyn Indexes,
    id: &Id,
    out: &Output,
    keys: &[&[u8]],
) -> Result<BTreeMap<Key, Lists>> {
    let mut found = BTreeMap::new();
    if out.live == 0 || keys.is_empty() {
        return Ok(found);
    }
    let page = ixs
        .index(id)?
        .get(&out.layers, out.head, keys, &Query::default())
        .await?;
    for i in 0..page.run.len() {
        let w = word(page.run.new_version(page.run.rows(i).start))?;
        found.insert(page.run.key(i).into(), decode(w)?);
    }
    Ok(found)
}

/// Per output name, each output key's input keys (sorted): the links read
/// backwards, for the keys a batch asks about.
pub type Claimants = BTreeMap<Key, BTreeMap<Key, Vec<Key>>>;

/// What a batch writes to the links: each input key whose entry changes,
/// with its new lists (none: it feeds only outputs keyed like the input),
/// or None for an entry that goes.
pub type Delta = BTreeMap<Key, Option<Lists>>;

/// `keys` (sorted, distinct) prefix-shared, each followed by `put(value)`.
fn put_keyed<V>(e: &mut Enc, by: &BTreeMap<Key, V>, mut put: impl FnMut(&mut Enc, &V)) {
    let keys: Vec<Key> = by.keys().cloned().collect();
    put_keys(e, &keys);
    for v in by.values() {
        put(e, v);
    }
}

fn get_keyed<V>(
    d: &mut Dec<'_>,
    mut get: impl FnMut(&mut Dec<'_>) -> Result<V>,
) -> Result<BTreeMap<Key, V>> {
    let keys = get_keys(d)?;
    if keys.windows(2).any(|w| w[0] >= w[1]) {
        return format("links: keys are sorted and distinct");
    }
    let mut by = BTreeMap::new();
    for k in keys {
        by.insert(k, get(d)?);
    }
    Ok(by)
}

/// The one input key outside a delta that fed an output key before, where
/// it had one, by (output name, output key): what the inverse, which holds
/// only output keys of two inputs or more, does not say. The commit checks
/// each against the owner's links.
pub type Owners = BTreeMap<(Key, Key), Key>;

pub fn encode_delta(delta: &Delta, owners: &Owners) -> Vec<u8> {
    let mut e = Enc::new();
    put_keyed(&mut e, delta, |e, lists| {
        put_entry(e, lists.as_ref().map(encode).as_deref())
    });
    put_owners(
        &mut e,
        owners.iter().map(|((n, x), o)| (&n[..], &x[..], &o[..])),
    );
    e.buf
}

/// Owners, `(name, key, owner)` sorted by name then key: their count, then
/// each as three byte strings.
pub(crate) fn put_owners<'a>(
    e: &mut Enc,
    owners: impl ExactSizeIterator<Item = (&'a [u8], &'a [u8], &'a [u8])>,
) {
    e.uv(owners.len() as u64);
    for (n, x, o) in owners {
        e.bytes(n);
        e.bytes(x);
        e.bytes(o);
    }
}

type Owner<'a> = (&'a [u8], &'a [u8], &'a [u8]);

fn get_owners<'a>(d: &mut Dec<'a>) -> Result<Vec<Owner<'a>>> {
    let n = d.count()?;
    let mut found = Vec::with_capacity(n);
    for _ in 0..n {
        found.push((d.bytes()?, d.bytes()?, d.bytes()?));
    }
    if found
        .windows(2)
        .any(|w| (w[0].0, w[0].1) >= (w[1].0, w[1].1))
    {
        return format("links: owners are sorted and distinct");
    }
    Ok(found)
}

/// A delta's value: `0` for an entry that goes, `1` then the entry's word.
pub(crate) fn put_entry(e: &mut Enc, word: Option<&[u8]>) {
    match word {
        None => e.u8(0),
        Some(w) => {
            e.u8(1);
            e.bytes(w);
        }
    }
}

fn get_entry<'a>(d: &mut Dec<'a>) -> Result<Option<&'a [u8]>> {
    match d.u8()? {
        0 => Ok(None),
        1 => Ok(Some(d.bytes()?)),
        t => format(format!("links: a delta's entry tagged {t}")),
    }
}

pub fn decode_delta(b: &[u8]) -> Result<(Delta, Owners)> {
    let mut d = Dec::new(b);
    let delta = get_keyed(&mut d, |d| get_entry(d)?.map(decode).transpose())?;
    let owners = get_owners(&mut d)?
        .into_iter()
        .map(|(n, x, o)| ((n.into(), x.into()), o.into()))
        .collect();
    d.end()?;
    Ok((delta, owners))
}

/// What the engine says of each input key outside a batch that its
/// computations read ([`resolve::Outside`]), by key.
pub fn encode_outside(by: &BTreeMap<Key, resolve::Outside>) -> Vec<u8> {
    let mut e = Enc::new();
    put_keyed(&mut e, by, |e, v| match v {
        resolve::Outside::Current => e.u8(0),
        resolve::Outside::Changed(l) => {
            e.u8(1);
            e.bytes(&encode(l));
        }
        resolve::Outside::Deleted(l) => {
            e.u8(2);
            e.bytes(&encode(l));
        }
    });
    e.buf
}

pub fn decode_outside(b: &[u8]) -> Result<BTreeMap<Key, resolve::Outside>> {
    let mut d = Dec::new(b);
    let by = get_keyed(&mut d, |d| {
        Ok(match d.u8()? {
            0 => resolve::Outside::Current,
            1 => resolve::Outside::Changed(decode(d.bytes()?)?),
            2 => resolve::Outside::Deleted(decode(d.bytes()?)?),
            t => return format(format!("links: an outside verdict tagged {t}")),
        })
    })?;
    d.end()?;
    Ok(by)
}

/// Claimants as [`backward`] writes them: per output name, its keys, then
/// each key's input keys.
pub fn decode_claimants(b: &[u8]) -> Result<Claimants> {
    let mut d = Dec::new(b);
    let c = get_keyed(&mut d, |d| get_keyed(d, get_keys))?;
    d.end()?;
    Ok(c)
}

/// What a batch needs of the links before it calls anything: what each of
/// its input keys fed (`fed`), and the keys outside it tied to its keys by
/// a group that did not commit (`bring`, [`crate::outcomes::commit::relatives`]):
/// the batch brings them along, so the group is processed together. The
/// output keys it touches are asked about after ([`backward`]), unless the
/// links are `empty`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Known {
    pub fed: BTreeMap<Key, Lists>,
    pub empty: bool,
    /// Sorted.
    pub bring: Vec<Key>,
}

impl Known {
    /// The links of `keys` (sorted, distinct), and the keys outside them
    /// their records in `failures` tie them to.
    pub async fn read(
        ixs: &dyn Indexes,
        links: (&Id, &Output),
        failures: (&Id, &Output),
        keys: &[&[u8]],
    ) -> Result<Known> {
        let (id, out) = links;
        let found = crate::outcomes::commit::relatives(ixs, failures.0, failures.1, keys).await?;
        Ok(Known {
            fed: forward(ixs, id, out, keys).await?,
            empty: out.live == 0,
            bring: found
                .into_iter()
                .filter(|k| keys.binary_search(&&k[..]).is_err())
                .collect(),
        })
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut e = Enc::new();
        e.u8(self.empty as u8);
        put_keyed(&mut e, &self.fed, |e, lists| e.bytes(&encode(lists)));
        put_keys(&mut e, &self.bring);
        e.buf
    }

    pub fn decode(b: &[u8]) -> Result<Known> {
        let mut d = Dec::new(b);
        let empty = d.u8()? != 0;
        let fed = get_keyed(&mut d, |d| decode(d.bytes()?))?;
        let bring = get_keys(&mut d)?;
        d.end()?;
        Ok(Known { fed, empty, bring })
    }
}

/// What a re-keyed batch asks the engine in one round: the output keys whose
/// claimants it needs (`pairs`, [`encode_pairs`]); those of them no batch
/// key's stored links name (`unnamed`, the same encoding), whose one input,
/// if they have one, the inverse does not hold and the batch does not know;
/// and input keys outside it it must bring along (failures whose cause it
/// processes), each to be said owed or not; and input keys outside it that
/// a read found absent (`absent`), which it takes in as deletions.
pub fn encode_question(pairs: &[u8], unnamed: &[u8], keys: &[Key], absent: &[Key]) -> Vec<u8> {
    let mut e = Enc::new();
    e.bytes(pairs);
    e.bytes(unnamed);
    put_keys(&mut e, keys);
    put_keys(&mut e, absent);
    e.buf
}

/// A question's parts: its pairs, its unnamed pairs, its keys, its absent
/// keys.
pub type Question<'a> = (&'a [u8], &'a [u8], Vec<Key>, Vec<Key>);

pub fn decode_question(b: &[u8]) -> Result<Question<'_>> {
    let mut d = Dec::new(b);
    let pairs = d.bytes()?;
    let unnamed = d.bytes()?;
    let keys = get_keys(&mut d)?;
    let absent = get_keys(&mut d)?;
    d.end()?;
    if keys.windows(2).any(|w| w[0] >= w[1]) || absent.windows(2).any(|w| w[0] >= w[1]) {
        return format("links: keys are sorted and distinct");
    }
    Ok((pairs, unnamed, keys, absent))
}

/// Pairs as [`encode_pairs`] writes them, decoded, sorted.
pub fn decode_pairs(b: &[u8]) -> Result<Vec<(Key, Key)>> {
    let mut d = Dec::new(b);
    let names = get_keys(&mut d)?;
    let mut found = vec![];
    for n in names {
        for x in get_keys(&mut d)? {
            found.push((n.clone(), x));
        }
    }
    d.end()?;
    Ok(found)
}

/// Claimants as [`backward`] encodes them: per output name, its keys, then
/// each key's input keys.
pub fn encode_claimants(c: &Claimants) -> Vec<u8> {
    let mut e = Enc::new();
    put_keyed(&mut e, c, |e, by| {
        put_keyed(e, by, |e, ins| put_keys(e, ins))
    });
    e.buf
}

/// The one input key of each of `wanted` (output name, output key, sorted)
/// that the links name: one streaming pass over them, a block of entries at
/// a time, keeping only what it finds of `wanted`, and ending once each has
/// its input. For the output keys of one input (the inverse does not hold
/// them) that no batch key names: a round's every such key at once, never a
/// pass per key.
pub async fn owners(
    ixs: &dyn Indexes,
    links: (&Id, &Output),
    wanted: &[(Key, Key)],
) -> Result<BTreeMap<(Key, Key), Key>> {
    let (id, out) = links;
    let mut found = BTreeMap::new();
    if out.live == 0 || wanted.is_empty() {
        return Ok(found);
    }
    let ix = ixs.index(id)?;
    let mut after: Option<Vec<u8>> = None;
    let mut pairs = Pairs::default();
    loop {
        let q = Query {
            after: after.take(),
            limit: Some(4096),
            ..Default::default()
        };
        let page = ix.scan(&out.layers, out.head, &q).await?;
        for i in 0..page.run.len() {
            pairs.read(word(page.run.new_version(page.run.rows(i).start))?, false)?;
            for j in 0..pairs.pairs.len() {
                let pair = pairs.pair(j);
                if let Ok(w) = wanted.binary_search_by(|(n, x)| (&n[..], &x[..]).cmp(&pair)) {
                    found
                        .entry(wanted[w].clone())
                        .or_insert_with(|| page.run.key(i).into());
                }
            }
        }
        if found.len() == wanted.len() {
            break;
        }
        match page.next {
            Some(n) => after = Some(n),
            None => break,
        }
    }
    Ok(found)
}

/// The engine's answer to one round of a re-keyed batch's questions.
#[derive(Clone, Debug, Default)]
pub struct Round {
    /// The claimants of the output keys asked, as [`backward`] encodes them.
    pub claimants: Vec<u8>,
    /// What the engine says of each input key outside the batch that the
    /// round reached: a claimant, a key to bring along, or a key whose
    /// failure names a key pulled in now as its cause.
    pub verdicts: BTreeMap<Key, resolve::Outside>,
    /// The version each of them is read at: upstream's at the plan's head
    /// (absent: deleted).
    pub versions: BTreeMap<Key, crate::codec::Ver>,
    /// The keys it pulls in, owed, as the batch's commit takes them.
    pub pulled: crate::plan::Pulled,
    /// The engine's state contradicts itself: the links name a claimant that
    /// neither the partition nor upstream holds. Not the asset's failure:
    /// the batch fails, naming the edge and both keys.
    pub broken: Option<String>,
}

/// One round of a re-keyed batch's questions (per-key §17), for its keyed
/// input `input` of `plan`: the claimants of the output keys asked, and what
/// the engine says of each input key outside the batch (the plan's keys and
/// `pulled`, those pulled in so far) that they or `question`'s keys name, as
/// the key-list planner takes it at the plan's head. An owed one joins the
/// batch, and so, in turn, do the owed keys whose failures name it as their
/// cause.
///
/// Who feeds an output key asked, in order: its entry in the inverse, if it
/// has one (two inputs or more); else, if a batch key's stored links name
/// it, that key alone, which the batch knows; else, if its output's index
/// holds it (`outputs`, each output's record by name), the one input the
/// links name, found by one pass over them for every such key of the round
/// ([`owners`]); else nobody.
#[allow(clippy::too_many_arguments)]
pub async fn round(
    ixs: &dyn Indexes,
    view: &crate::plan::View,
    plan: &crate::plan::Plan,
    input: usize,
    records: Records<'_>,
    failures: (&Id, &Output),
    outputs: &BTreeMap<Key, (Id, Output)>,
    question: &[u8],
    pulled: &std::collections::BTreeSet<Key>,
) -> Result<Round> {
    use std::collections::BTreeSet;
    let Some(p) = plan.inputs.get(input) else {
        return invalid("no such keyed input in the plan");
    };
    let (pairs, unnamed, keys, absent) = decode_question(question)?;
    let (iid, iout) = records.inverse;
    let mut claimants = backward(ixs, iid, iout, pairs).await?;
    let mut decoded = decode_claimants(&claimants)?;
    // The unnamed keys the inverse does not hold that their output holds:
    // each has one input, outside the batch.
    let lone: Vec<(Key, Key)> = decode_pairs(unnamed)?
        .into_iter()
        .filter(|(n, x)| !decoded.get(n).is_some_and(|by| by.contains_key(x)))
        .collect();
    let mut present: Vec<(Key, Key)> = vec![];
    for run in lone.chunk_by(|a, b| a.0 == b.0) {
        let Some((oid, out)) = outputs.get(&run[0].0).filter(|(_, o)| o.live > 0) else {
            continue;
        };
        let ks: Vec<&[u8]> = run.iter().map(|(_, x)| &x[..]).collect();
        let page = ixs
            .index(oid)?
            .get(&out.layers, out.head, &ks, &Query::default())
            .await?;
        for i in 0..page.run.len() {
            if !matches!(
                page.run.new_version(page.run.rows(i).start),
                Version::Absent
            ) {
                present.push((run[0].0.clone(), page.run.key(i).into()));
            }
        }
    }
    if !present.is_empty() {
        for ((n, x), owner) in owners(ixs, records.links, &present).await? {
            decoded.entry(n).or_default().insert(x, vec![owner]);
        }
        claimants = encode_claimants(&decoded);
    }
    let in_batch =
        |k: &Key| p.keys.binary_search_by(|c| c.key.cmp(k)).is_ok() || pulled.contains(k);
    // Keys a read found absent, where upstream lists them: pulled in as
    // deletions, whatever the planner says of them.
    let force: BTreeSet<Key> = absent.iter().filter(|k| !in_batch(k)).cloned().collect();
    let named: BTreeMap<&Key, (&Key, &Key)> = decoded
        .iter()
        .flat_map(|(o, by)| {
            by.iter()
                .flat_map(move |(x, ins)| ins.iter().map(move |i| (i, (o, x))))
        })
        .filter(|(i, _)| !in_batch(i))
        .collect();
    let mut wanted: BTreeSet<Key> = named.keys().map(|k| (*k).clone()).collect();
    wanted.extend(keys.into_iter().filter(|k| !in_batch(k)));
    wanted.extend(force.iter().cloned());
    let mut asked: BTreeSet<Key> = BTreeSet::new();
    let mut cands: BTreeMap<Key, crate::plan::Cand> = BTreeMap::new();
    let mut found: Vec<(crate::plan::Cand, u64, Option<u64>)> = vec![];
    loop {
        let ask: Vec<Key> = wanted.difference(&asked).cloned().collect();
        if ask.is_empty() {
            break;
        }
        asked.extend(ask.iter().cloned());
        let (cs, f) = crate::plan::pull(view, plan, input, &ask, &force, ixs).await?;
        cands.extend(cs.into_iter().map(|c| (c.key.clone(), c)));
        let now: Vec<&[u8]> = f.cands.iter().map(|c| &c.key[..]).collect();
        let theirs = crate::outcomes::commit::relatives(ixs, failures.0, failures.1, &now).await?;
        wanted.extend(theirs.into_iter().filter(|k| !in_batch(k)));
        found.extend(
            f.cands
                .into_iter()
                .zip(f.progress)
                .zip(f.records)
                .map(|((c, p), r)| (c, p, r)),
        );
    }
    found.sort_by(|a, b| a.0.key.cmp(&b.0.key));
    let mut round = Round {
        claimants,
        ..Default::default()
    };
    // A claimant the links name is held by the partition (the links list only
    // what a batch committed), so the planner finds it, owed or not.
    if let Some((i, (o, x))) = named.iter().find(|(i, _)| !cands.contains_key(**i)) {
        let s = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
        round.broken = Some(format!(
            "links of {}: input key {:?} feeds {}'s output key {:?}, yet neither the partition nor upstream holds it",
            s(&p.edge),
            s(i),
            s(o),
            s(x)
        ));
        return Ok(round);
    }
    let lid = records.links;
    let keys: Vec<&[u8]> = found.iter().map(|f| &f.0.key[..]).collect();
    let fed = forward(ixs, lid.0, lid.1, &keys).await?;
    for (k, c) in &cands {
        let lists = fed.get(k).cloned().unwrap_or_default();
        let v = match c.class {
            _ if force.contains(k) => resolve::Outside::Deleted(lists),
            crate::progress::Class::Unchanged => resolve::Outside::Current,
            crate::progress::Class::Removed => resolve::Outside::Deleted(lists),
            _ => resolve::Outside::Changed(lists),
        };
        round.verdicts.insert(k.clone(), v);
        let version = match force.contains(k) {
            true => crate::codec::Ver::Absent,
            false => c.version.clone(),
        };
        round.versions.insert(k.clone(), version);
    }
    for (c, progress, record) in found {
        round.pulled.progress.push(progress);
        round.pulled.records.push(record);
        round.pulled.cands.push(c);
    }
    Ok(round)
}

/// One edge's records: the links and the inverse, each with its output as
/// the state holds it.
#[derive(Clone, Copy)]
pub struct Records<'a> {
    pub links: (&'a Id, &'a Output),
    pub inverse: (&'a Id, &'a Output),
}

/// The claimants of the output keys `asked` ([`encode_pairs`]), as the
/// inverse holds them at its head: those that have any, encoded
/// ([`decode_claimants`]). One point lookup, read and written in place.
pub async fn backward(ixs: &dyn Indexes, id: &Id, out: &Output, asked: &[u8]) -> Result<Vec<u8>> {
    // The inverse's keys asked, in its order: each output's name, a NUL, a key.
    let mut d = Dec::new(asked);
    let mut names = Strs::default();
    let n = d.count()?;
    names.read_shared(&mut d, n)?;
    if !names.ascend(0) {
        return format("links: keys are sorted and distinct");
    }
    let (mut keys, mut xs) = (Strs::default(), Strs::default());
    for i in 0..n {
        let m = d.count()?;
        xs.clear();
        xs.read_shared(&mut d, m)?;
        if !xs.ascend(0) {
            return format("links: keys are sorted and distinct");
        }
        for j in 0..m {
            keys.push_inverse_key(names.get(i), xs.get(j));
        }
    }
    d.end()?;
    let mut e = Enc::new();
    if out.live == 0 || keys.len() == 0 {
        put_keys::<&[u8]>(&mut e, &[]);
        return Ok(e.buf);
    }
    let refs: Vec<&[u8]> = (0..keys.len()).map(|i| keys.get(i)).collect();
    let page = ixs
        .index(id)?
        .get(&out.layers, out.head, &refs, &Query::default())
        .await?;
    // Found, by name then key: the names, each one's keys, then each key's
    // claimants as the inverse words them.
    type Found<'a> = (&'a [u8], &'a [u8], &'a [u8]); // name, key, its claimants' word
    let mut found: Vec<Found> = Vec::with_capacity(page.run.len());
    for i in 0..page.run.len() {
        let key = page.run.key(i);
        let Some(at) = key.iter().position(|b| *b == 0) else {
            return format("links: an inverse key without its output's name");
        };
        let w = word(page.run.new_version(page.run.rows(i).start))?;
        found.push((&key[..at], &key[at + 1..], w));
    }
    let by: Vec<&[Found]> = found.chunk_by(|a, b| a.0 == b.0).collect();
    put_keys(&mut e, &by.iter().map(|r| r[0].0).collect::<Vec<_>>());
    for run in &by {
        put_keys(&mut e, &run.iter().map(|f| f.1).collect::<Vec<_>>());
        for (_, _, w) in run.iter() {
            e.buf.extend_from_slice(w);
        }
    }
    Ok(e.buf)
}

/// (output name, key) pairs, sorted, as the keys asked of [`backward`]: per
/// name, its keys.
pub fn encode_pairs<K: AsRef<[u8]>>(pairs: &[(K, K)]) -> Vec<u8> {
    let by: Vec<&[(K, K)]> = pairs
        .chunk_by(|a, b| a.0.as_ref() == b.0.as_ref())
        .collect();
    let mut e = Enc::new();
    put_keys(
        &mut e,
        &by.iter().map(|r| r[0].0.as_ref()).collect::<Vec<_>>(),
    );
    for run in by {
        put_keys(
            &mut e,
            &run.iter().map(|p| p.1.as_ref()).collect::<Vec<_>>(),
        );
    }
    e.buf
}

/// Byte strings in one buffer, each named by its place: a batch's keys
/// without an allocation each.
#[derive(Default)]
struct Strs {
    bytes: Vec<u8>,
    ends: Vec<u32>,
}

impl Strs {
    fn len(&self) -> usize {
        self.ends.len()
    }

    fn get(&self, i: usize) -> &[u8] {
        let a = if i == 0 { 0 } else { self.ends[i - 1] as usize };
        &self.bytes[a..self.ends[i] as usize]
    }

    fn clear(&mut self) {
        self.bytes.clear();
        self.ends.clear();
    }

    /// Appends the key that shares `shared` bytes with key `prev` (or with
    /// nothing), then `rest`.
    fn push_shared(&mut self, prev: Option<usize>, shared: usize, rest: &[u8]) -> Result<()> {
        let from = prev.map_or(0..0, |p| {
            let a = if p == 0 { 0 } else { self.ends[p - 1] as usize };
            a..self.ends[p] as usize
        });
        if shared > from.len() {
            return format("links: a key shares more than the previous key holds");
        }
        self.bytes
            .extend_from_within(from.start..from.start + shared);
        self.bytes.extend_from_slice(rest);
        self.ends.push(self.bytes.len() as u32);
        Ok(())
    }

    /// Appends the `n` keys `put_shared` wrote.
    fn read_shared(&mut self, d: &mut Dec<'_>, n: usize) -> Result<()> {
        for j in 0..n {
            let shared = d.uv()? as usize;
            let rest = d.bytes()?;
            let prev = (j > 0).then(|| self.len() - 1);
            self.push_shared(prev, shared, rest)?;
        }
        Ok(())
    }

    /// Appends the key of output `name`'s key `x` in the inverse: the name, a
    /// NUL, the key. An output's name holds no NUL, so the inverse is sorted
    /// by name, then by key.
    fn push_inverse_key(&mut self, name: &[u8], x: &[u8]) {
        self.bytes.extend_from_slice(name);
        self.bytes.push(0);
        self.bytes.extend_from_slice(x);
        self.ends.push(self.bytes.len() as u32);
    }

    /// Whether keys `from..` ascend, each once.
    fn ascend(&self, from: usize) -> bool {
        (from + 1..self.len()).all(|i| self.get(i - 1) < self.get(i))
    }
}

/// A links value as (output, key) pairs, sorted: each output's name and keys
/// in `strs`, a pair naming both by place.
#[derive(Default)]
struct Pairs {
    strs: Strs,
    pairs: Vec<(u32, u32)>,
}

impl Pairs {
    /// The pairs of links value `v`; `check`: refuse names that do not
    /// ascend, or a list whose keys do not ascend each once.
    fn read(&mut self, v: &[u8], check: bool) -> Result<()> {
        self.strs.clear();
        self.pairs.clear();
        let mut d = Dec::new(v);
        let mut prev: Option<(usize, std::ops::Range<usize>)> = None; // name, its pairs
        while !d.done() {
            self.strs.push_shared(None, 0, d.bytes()?)?;
            let name = self.strs.len() - 1;
            if check
                && prev
                    .as_ref()
                    .is_some_and(|(p, _)| self.strs.get(*p) >= self.strs.get(name))
            {
                return invalid("links: outputs are named once each, in order");
            }
            let n = d.count()?;
            let start = self.pairs.len();
            if n as u64 == SAME {
                let Some((_, list)) = &prev else {
                    return format("links: the first list cannot repeat a previous one");
                };
                for i in list.clone() {
                    self.pairs.push((name as u32, self.pairs[i].1));
                }
            } else {
                let from = self.strs.len();
                self.strs.read_shared(&mut d, n)?;
                if check && !self.strs.ascend(from) {
                    return invalid("links: a list is sorted, distinct and not empty");
                }
                self.pairs
                    .extend((from..self.strs.len()).map(|x| (name as u32, x as u32)));
            }
            prev = Some((name, start..self.pairs.len()));
        }
        Ok(())
    }

    fn pair(&self, i: usize) -> (&[u8], &[u8]) {
        let (n, x) = self.pairs[i];
        (self.strs.get(n as usize), self.strs.get(x as usize))
    }
}

/// Builds the next commits of an edge's links and inverse from a batch's
/// `delta` ([`encode_delta`]): each links entry it names that differs from
/// the record's is rewritten, written where there was none (empty, for a
/// key that feeds only outputs keyed like the input), or removed. The
/// inverse holds an output key only while it has two inputs or more: one
/// whose inputs change is written when it has two or more after, removed
/// when it falls back to one or none. Its inputs before are its entry's, or
/// with none, the delta's keys that named it and the owner the delta names
/// for it (checked against that key's links). None when no links entry
/// changes; both commits otherwise (an inverse that does not change, as when
/// an input key moves between lists of one output key, builds none).
///
/// It holds the batch's keys and values in a few buffers, never a map per
/// key: a batch's commit costs about the bytes of its delta.
pub async fn commit(
    ixs: &dyn Indexes,
    records: Records<'_>,
    delta: &[u8],
    spec: Spec<'_>,
    inverse_spec: Spec<'_>,
) -> Result<Option<(Built, Option<Built>)>> {
    let mut d = Dec::new(delta);
    let mut keys = Strs::default();
    let n = d.count()?;
    keys.read_shared(&mut d, n)?;
    if !keys.ascend(0) {
        return format("links: keys are sorted and distinct");
    }
    let values = (0..n)
        .map(|_| get_entry(&mut d))
        .collect::<Result<Vec<Option<&[u8]>>>>()?;
    let owners = get_owners(&mut d)?;
    d.end()?;
    let (id, out) = records.links;
    let refs: Vec<&[u8]> = (0..n).map(|i| keys.get(i)).collect();
    let held = if out.live == 0 || n == 0 {
        None
    } else {
        Some(
            ixs.index(id)?
                .get(&out.layers, out.head, &refs, &Query::default())
                .await?,
        )
    };
    // Each entry that changes, and each (output, key, input) it loses or
    // gains: the output by its place in `names`, the key in `xs`.
    let mut changes = Changes::new();
    let mut replaced: Vec<Option<&[u8]>> = vec![]; // what each change replaces
    let mut names: Vec<Vec<u8>> = vec![];
    let mut xs = Strs::default();
    let mut moved: Vec<(u32, u32, u32, bool)> = vec![]; // name, key, input, gained
    let mut kept: Vec<(u32, u32, u32)> = vec![]; // name, key, input: named before and after
    let (mut before, mut now) = (Pairs::default(), Pairs::default());
    let mut found = 0;
    for (i, v) in values.iter().enumerate() {
        let k = keys.get(i);
        let mut stored: Option<&[u8]> = None;
        if let Some(page) = &held {
            while found < page.run.len() && page.run.key(found) < k {
                found += 1;
            }
            if found < page.run.len() && page.run.key(found) == k {
                stored = Some(word(page.run.new_version(page.run.rows(found).start))?);
            }
        }
        if stored.is_none() && v.is_none() {
            continue;
        }
        before.read(stored.unwrap_or_default(), false)?;
        now.read(v.unwrap_or_default(), true)?;
        let mut name_of = |n: &[u8]| -> u32 {
            match names.iter().position(|m| m == n) {
                Some(p) => p as u32,
                None => {
                    names.push(n.to_vec());
                    names.len() as u32 - 1
                }
            }
        };
        let start = moved.len();
        let (mut a, mut b) = (0, 0);
        while a < before.pairs.len() || b < now.pairs.len() {
            let order = match (a < before.pairs.len(), b < now.pairs.len()) {
                (true, true) => before.pair(a).cmp(&now.pair(b)),
                (true, false) => std::cmp::Ordering::Less,
                _ => std::cmp::Ordering::Greater,
            };
            let ((name, x), gained) = match order {
                std::cmp::Ordering::Equal => {
                    let (name, x) = before.pair(a);
                    xs.push_shared(None, 0, x)?;
                    kept.push((name_of(name), xs.len() as u32 - 1, i as u32));
                    a += 1;
                    b += 1;
                    continue;
                }
                std::cmp::Ordering::Less => {
                    a += 1;
                    (before.pair(a - 1), false)
                }
                std::cmp::Ordering::Greater => {
                    b += 1;
                    (now.pair(b - 1), true)
                }
            };
            xs.push_shared(None, 0, x)?;
            moved.push((name_of(name), xs.len() as u32 - 1, i as u32, gained));
        }
        if moved.len() == start && stored.is_some() == v.is_some() {
            continue; // what it holds already
        }
        match v {
            None => changes.push(k, Change::Removed)?,
            Some(v) => changes.push(k, Change::Upsert(Some(v)))?,
        }
        replaced.push(stored);
    }
    if changes.is_empty() {
        return Ok(None);
    }
    let links = build_replacing(
        ixs,
        id,
        out,
        Spec {
            mode: Mode::Patch,
            ..spec
        },
        &changes,
        |i| replaced[i].map_or(Version::Absent, Version::Bytes),
    )
    .await?;
    let Some(links) = links else {
        return Ok(None);
    };
    drop((changes, replaced));
    // The inverse: each output key whose inputs moved, its entry read, and
    // written or removed, in the inverse's order (name, NUL, key).
    let order = |p: &(u32, u32), q: &(u32, u32)| {
        (&names[p.0 as usize], xs.get(p.1 as usize))
            .cmp(&(&names[q.0 as usize], xs.get(q.1 as usize)))
    };
    moved.sort_unstable_by(|p, q| order(&(p.0, p.1), &(q.0, q.1)).then(p.2.cmp(&q.2)));
    kept.sort_unstable_by(|p, q| order(&(p.0, p.1), &(q.0, q.1)).then(p.2.cmp(&q.2)));
    let runs: Vec<&[(u32, u32, u32, bool)]> = moved
        .chunk_by(|p, q| p.0 == q.0 && xs.get(p.1 as usize) == xs.get(q.1 as usize))
        .collect();
    let mut asked = Strs::default();
    for r in &runs {
        asked.push_inverse_key(&names[r[0].0 as usize], xs.get(r[0].1 as usize));
    }
    let (iid, iout) = records.inverse;
    let refs: Vec<&[u8]> = (0..asked.len()).map(|i| asked.get(i)).collect();
    let claimed = if iout.live == 0 {
        None
    } else {
        Some(
            ixs.index(iid)?
                .get(&iout.layers, iout.head, &refs, &Query::default())
                .await?,
        )
    };
    // The owners the delta names, of keys with no entry: each must name the
    // output key in its links, and be no key of the delta.
    let owner_of = |name: &[u8], x: &[u8]| -> Option<&[u8]> {
        owners
            .binary_search_by(|(n, k, _)| (*n, *k).cmp(&(name, x)))
            .ok()
            .map(|i| owners[i].2)
    };
    let mut named: Vec<&[u8]> = owners.iter().map(|o| o.2).collect();
    named.sort_unstable();
    named.dedup();
    if named.iter().any(|o| keys_find(&keys, o).is_some()) {
        return invalid("links: an owner named beside the delta is a key of it");
    }
    let owned = forward(ixs, id, out, &named).await?;
    let mut ichanges = Changes::new();
    let mut ireplaced: Vec<Option<&[u8]>> = vec![];
    let mut was = Strs::default();
    let mut e = Enc::new();
    let mut found = 0;
    let mut k0 = 0;
    for (r, run) in runs.iter().enumerate() {
        let k = asked.get(r);
        let (name, x) = (&names[run[0].0 as usize][..], xs.get(run[0].1 as usize));
        while k0 < kept.len() && order(&(kept[k0].0, kept[k0].1), &(run[0].0, run[0].1)).is_lt() {
            k0 += 1;
        }
        let mut k1 = k0;
        while k1 < kept.len() && order(&(kept[k1].0, kept[k1].1), &(run[0].0, run[0].1)).is_eq() {
            k1 += 1;
        }
        was.clear();
        let mut stored = None;
        if let Some(page) = &claimed {
            while found < page.run.len() && page.run.key(found) < k {
                found += 1;
            }
            if found < page.run.len() && page.run.key(found) == k {
                let w = word(page.run.new_version(page.run.rows(found).start))?;
                stored = Some(w);
                let mut d = Dec::new(w);
                let n = d.count()?;
                was.read_shared(&mut d, n)?;
            }
        }
        let mut ins: Vec<&[u8]> = Vec::with_capacity(was.len() + run.len() + (k1 - k0) + 1);
        if stored.is_some() {
            ins.extend((0..was.len()).map(|i| was.get(i)));
        } else {
            // One input or none before: the delta's keys that named it, or
            // the owner it names.
            ins.extend(kept[k0..k1].iter().map(|m| keys.get(m.2 as usize)));
            ins.extend(run.iter().filter(|m| !m.3).map(|m| keys.get(m.2 as usize)));
            if let Some(o) = owner_of(name, x) {
                let feeds = owned
                    .get(o)
                    .and_then(|l| l.get(name))
                    .is_some_and(|l| l.binary_search_by(|y| (**y).cmp(x)).is_ok());
                if !feeds {
                    return invalid(format!(
                        "links: {} is named the owner of an output key it does not feed",
                        String::from_utf8_lossy(o)
                    ));
                }
                ins.push(o);
            }
            ins.sort_unstable();
            ins.dedup();
        }
        k0 = k1;
        let len = ins.len();
        // A key moves at most once a batch: lost, or gained, not both.
        ins.retain(|i| !run.iter().any(|m| !m.3 && keys.get(m.2 as usize) == *i));
        let lost = ins.len() != len;
        let mut gained = false;
        for m in run.iter().filter(|m| m.3) {
            let k = keys.get(m.2 as usize);
            if let Err(at) = ins.binary_search(&k) {
                ins.insert(at, k);
                gained = true;
            }
        }
        if !lost && !gained {
            continue;
        }
        if ins.len() >= 2 {
            e.buf.clear();
            put_keys(&mut e, &ins);
            ichanges.push(k, Change::Upsert(Some(&e.buf)))?;
        } else if stored.is_some() {
            ichanges.push(k, Change::Removed)?;
        } else {
            continue;
        }
        ireplaced.push(stored);
    }
    let inverse = if ichanges.is_empty() {
        None
    } else {
        build_replacing(
            ixs,
            iid,
            iout,
            Spec {
                mode: Mode::Patch,
                ..inverse_spec
            },
            &ichanges,
            |i| ireplaced[i].map_or(Version::Absent, Version::Bytes),
        )
        .await?
    };
    Ok(Some((links, inverse)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn k(s: &str) -> Key {
        s.as_bytes().into()
    }

    #[test]
    fn values_round_trip_and_share_prefixes() {
        let mut lists = Lists::new();
        lists.insert(k("a"), vec![k("run 12/a"), k("run 12/b")]);
        lists.insert(k("b"), vec![k("run 12/a"), k("run 12/b")]);
        lists.insert(k("c"), vec![k("x")]);
        let b = encode(&lists);
        assert_eq!(decode(&b).unwrap(), lists);
        // (1, "a") 2 (0, 8, "run 12/a") (7, 1, "b"); (1, "b") SAME; (1, "c") 1 (0, 1, "x")
        assert_eq!(b.len(), 2 + 1 + 10 + 3 + 2 + 1 + 2 + 1 + 3);
        assert!(decode(&[1, b'a', 0]).is_err());
        assert!(decode(&[1, b'a', 2, 3, 1, b'a']).is_err());
        assert!(decode(&[1, b'a', 1, 0, 1, b'x', 1, b'a', 1, 0, 1, b'y']).is_err());
    }

    #[test]
    fn deltas_and_known_round_trip() {
        let mut delta = Delta::new();
        delta.insert(
            k("a.csv"),
            Some([(k("out"), vec![k("01AB")])].into_iter().collect()),
        );
        delta.insert(k("a.pdf"), None);
        delta.insert(k("a.txt"), Some(Lists::new()));
        let mut owners = Owners::new();
        owners.insert((k("out"), k("01AC")), k("b.csv"));
        assert_eq!(
            decode_delta(&encode_delta(&delta, &owners)).unwrap(),
            (delta, owners)
        );
        let mut known = Known::default();
        known.fed.insert(
            k("a.csv"),
            [(k("out"), vec![k("01AB")])].into_iter().collect(),
        );
        assert_eq!(Known::decode(&known.encode()).unwrap(), known);
        // Asked pairs are claimants without their inputs: per name, its keys.
        let asked = encode_pairs(&[
            (k("out"), k("01AB")),
            (k("out"), k("01AC")),
            (k("p"), k("X")),
        ]);
        let mut e = Enc::new();
        put_keys(&mut e, &[k("out"), k("p")]);
        put_keys(&mut e, &[k("01AB"), k("01AC")]);
        put_keys(&mut e, &[k("X")]);
        assert_eq!(asked, e.buf);
    }
}
