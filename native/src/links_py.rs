//! `LinksResolver`: a re-keyed batch's rules (`solera_tracking::links::
//! resolve`, docs/per-key-processing.md §17) as the worker drives them. The
//! worker runs the calls and loads the values; this decides, from keys
//! alone, which calls, which results are taken, and what the links become.
//!
//! The worker's steps, in order: `claim` for each round-1 call as it ends,
//! then `first` (those that failed, were held or were not run). Then, while
//! `asked` names output keys: the engine's answer (`Tracking.links_round`)
//! goes to `answer`, and the keys it pulled in that `pending` names are
//! called in turn (`claim`, `first`). Then `plan` (round 2's calls),
//! `claim_second` for each and `second`, then `decide`, again after a store
//! refused output keys.
//!
//! What crosses is kept to what the worker acts on, never an object per key
//! where the batch's keys are many: a call's claims go in as it ends, and the
//! decision names the round-1 calls taken whole by their place in `changed`,
//! packed, and the keys that did not succeed alone.

use std::collections::{BTreeMap, BTreeSet};

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyString, PyTuple};
use solera_tracking as tr;
use tr::links::resolve::{self, Key, Outcome, Ran, Resolver, Returned, Source, Why};
use tr::links::Known;

use crate::guard;
use crate::index_py::key;
use crate::tracking_py::err;

/// A key the worker names, as the resolver holds it.
fn key_in(k: &Bound<'_, PyAny>) -> PyResult<Key> {
    Ok(Key::from(k.cast::<PyString>()?.to_str()?.as_bytes()))
}

#[pyclass(module = "solera._native")]
pub(crate) struct LinksResolver {
    r: Resolver,
    /// The links held nothing when the batch was planned: no claimant to ask.
    empty: bool,
    /// The changed keys in the order the worker named them: a round-1 call
    /// is named by its place. Keys pulled in follow the planned ones.
    order: Vec<Key>,
    ran: BTreeMap<Key, Ran>,
    second: Vec<Ran>,
    /// The outputs' names, held once: every call names them.
    names: Vec<Key>,
}

/// `{output: [key, ...]}` as a call's `Returned`, each output's name one of
/// `names` (added there the first time).
fn returned(by: &Bound<'_, PyAny>, names: &mut Vec<Key>) -> PyResult<Returned> {
    let by = by.cast::<PyDict>()?;
    // Sized as given: one call's claims are kept for the batch, a list each.
    let mut found = Vec::with_capacity(by.len());
    for (name, keys) in by.iter() {
        let mut ks = Vec::with_capacity(keys.len().unwrap_or(0));
        for k in keys.try_iter()? {
            ks.push(key_in(&k?)?);
        }
        let name = name.cast::<PyString>()?.to_str()?.as_bytes();
        let name = match names.iter().find(|n| &n[..] == name) {
            Some(n) => n.clone(),
            None => {
                names.push(Key::from(name));
                names[names.len() - 1].clone()
            }
        };
        found.push((name, ks));
    }
    Ok(resolve::returned(found))
}

fn keys_in(keys: &Bound<'_, PyAny>) -> PyResult<BTreeSet<Key>> {
    let mut found = BTreeSet::new();
    for k in keys.try_iter()? {
        found.insert(key_in(&k?)?);
    }
    Ok(found)
}

fn strs<'py>(py: Python<'py>, keys: &[Key]) -> PyResult<Bound<'py, PyList>> {
    PyList::new(py, keys.iter().map(|k| key(py, k)))
}

#[pymethods]
impl LinksResolver {
    /// `several`: a call may be given several input keys (a `dict[str, T]`
    /// parameter); `changed` and `deleted`: the batch's planned keys; `known`:
    /// `Tracking.links_known`'s answer; `unchanged`: the keys taken as they are (by `all` or a key
    /// list), which keep no record.
    #[new]
    #[pyo3(signature = (several, changed, deleted, known, unchanged=None))]
    fn new(
        several: bool,
        changed: &Bound<'_, PyAny>,
        deleted: &Bound<'_, PyAny>,
        known: &[u8],
        unchanged: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<LinksResolver> {
        guard(|| {
            let known = Known::decode(known).map_err(err)?;
            let mut order = Vec::new();
            for k in changed.try_iter()? {
                order.push(key_in(&k?)?);
            }
            let changed: BTreeSet<Key> = order.iter().cloned().collect();
            let deleted = keys_in(deleted)?;
            if changed.intersection(&deleted).next().is_some() {
                return Err(PyValueError::new_err("a key both changed and deleted"));
            }
            let mut r = Resolver::new(several, changed, deleted, known.fed);
            r.bring(known.bring.iter().map(|k| Key::from(&k[..])));
            if let Some(u) = unchanged {
                r.unchanged(keys_in(u)?);
            }
            Ok(LinksResolver {
                r,
                empty: known.empty,
                order,
                ran: BTreeMap::new(),
                second: vec![],
                names: vec![],
            })
        })
    }

    /// A round-1 call that ended: the claims of changed key `key`, `{output:
    /// [key]}` (an output not named: no change).
    fn claim(&mut self, key: &Bound<'_, PyAny>, claims: &Bound<'_, PyAny>) -> PyResult<()> {
        guard(|| {
            let k = key.cast::<PyString>()?.to_str()?.as_bytes();
            let k = self.r.changed_key(k).unwrap_or_else(|| Key::from(k)); // the batch's copy, shared
            let ran = Ran::Ok(returned(claims, &mut self.names)?);
            self.ran.insert(k, ran);
            Ok(())
        })
    }

    /// A round of round-1 calls ends: `failed` the keys whose call raised,
    /// `held` those whose value could not be loaded at a version the batch
    /// can trust, `not_run` those a cancel kept from running.
    #[pyo3(signature = (failed, held=None, not_run=None))]
    fn first(
        &mut self,
        failed: &Bound<'_, PyAny>,
        held: Option<&Bound<'_, PyAny>>,
        not_run: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        guard(|| {
            let mut ran = std::mem::take(&mut self.ran);
            for (keys, r) in [
                (Some(failed), Ran::Failed),
                (held, Ran::Held),
                (not_run, Ran::Interrupted),
            ] {
                for k in keys
                    .into_iter()
                    .flat_map(|ks| ks.try_iter().into_iter().flatten())
                {
                    ran.insert(key_in(&k?)?, r.clone());
                }
            }
            self.r.first(ran);
            Ok(())
        })
    }

    /// What the engine must say (`Tracking.links_round`): the output keys
    /// whose claimants it needs, and the keys outside the batch to bring
    /// along (`links::encode_question`); None when there is nothing to ask.
    fn asked<'py>(&mut self, py: Python<'py>) -> Option<Bound<'py, PyBytes>> {
        let asked = self.r.asked();
        let none = asked.is_empty();
        let pairs = tr::links::encode_pairs(asked);
        let unnamed = tr::links::encode_pairs(self.r.unnamed());
        let keys = self.r.brought();
        let absent = self.r.found_absent();
        if none && keys.is_empty() && absent.is_empty() {
            return None;
        }
        if self.empty && keys.is_empty() && absent.is_empty() {
            // No links: no claimant, no input outside the batch.
            self.r.answer(&Default::default(), BTreeMap::new());
            return None;
        }
        let keys: Vec<tr::progress::Key> = keys.iter().map(|k| k[..].into()).collect();
        let absent: Vec<tr::progress::Key> = absent.iter().map(|k| k[..].into()).collect();
        Some(PyBytes::new(
            py,
            &tr::links::encode_question(&pairs, &unnamed, &keys, &absent),
        ))
    }

    /// The engine's answer to `asked`: `claimants` and `outside`, as
    /// `Tracking.links_round` returns them.
    fn answer(&mut self, claimants: &[u8], outside: &[u8]) -> PyResult<()> {
        let claimants = tr::links::decode_claimants(claimants).map_err(err)?;
        let outside = tr::links::decode_outside(outside).map_err(err)?;
        self.r.answer(&claimants, outside);
        Ok(())
    }

    /// The keys pulled in whose round-1 call is still to make, sorted: their
    /// places in `changed` follow the planned keys'.
    fn pending<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let pending = self.r.pending();
        self.order.extend(pending.iter().cloned());
        strs(py, &pending)
    }

    /// Keys read outside the plan that the load found absent: the batch
    /// takes them in as deletions (`Resolver::absent`).
    fn absent(&mut self, keys: &Bound<'_, PyAny>) -> PyResult<()> {
        guard(|| {
            self.r.absent(keys_in(keys)?);
            Ok(())
        })
    }

    /// The keys pulled in so far, sorted.
    fn pulled<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        PyList::new(py, self.r.pulled().iter().map(|k| key(py, k)))
    }

    /// Round 2's calls: `[(inputs, [(output, key), ...]), ...]`.
    fn plan<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let calls = self.r.plan().to_vec();
        self.second = vec![Ran::Interrupted; calls.len()];
        let out = PyList::empty(py);
        for c in &calls {
            let wants = PyList::empty(py);
            for (name, k) in &c.wants {
                wants.append((key(py, name), key(py, k)))?;
            }
            out.append((strs(py, &c.inputs)?, wants))?;
        }
        Ok(out)
    }

    /// A round-2 call that ended: call `i`'s claims, `{output: [key]}`.
    fn claim_second(&mut self, i: usize, claims: &Bound<'_, PyAny>) -> PyResult<()> {
        guard(|| {
            let ran = Ran::Ok(returned(claims, &mut self.names)?);
            self.slot(i).map(|slot| *slot = ran)
        })
    }

    /// Round 2 ends: `failed` and `held` the calls that raised or could not
    /// load an input; any other neither claimed nor failed was not run.
    fn second(&mut self, failed: Vec<usize>, held: Vec<usize>) -> PyResult<()> {
        guard(|| {
            for i in failed {
                *self.slot(i)? = Ran::Failed;
            }
            for i in held {
                *self.slot(i)? = Ran::Held;
            }
            self.r.second(std::mem::take(&mut self.second));
            Ok(())
        })
    }

    /// What the batch does, the store having refused `refused` (`[(output,
    /// key)]`, each refused key's group whole): `{"taken": {output: (whole,
    /// parts)}, "removes": {output: [key]}, "failed": {key: (kind, why)},
    /// "links": bytes, "groups": {output: {key: group}}}`. `whole`: the
    /// round-1 calls whose every key of the output is taken, by their place
    /// in `changed`, as packed little-endian u32s; `parts`: `[(call, [key])]`,
    /// `call` a round-1 call's place in `changed` or `-1 - i` round-2 call
    /// `i`, with the keys taken from it (`None`: all it returned). `failed`
    /// names the batch's keys, pulled ones included, that did not end ok (a
    /// changed key) or removed (a deleted one): `kind` failed, interrupted or
    /// held; `why`, for failed, `("call",)`, `("conflict", output, key,
    /// inputs)`, `("computing", output, key, call)`, `("refused", output,
    /// key)` or `("blocked", output, key, by)` (`by` failing for one of the
    /// others). `groups`: the keys written or removed that share a group
    /// with another key of their output, each with its group's number.
    #[pyo3(signature = (refused=None))]
    fn decide<'py>(
        &self,
        py: Python<'py>,
        refused: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyDict>> {
        guard(|| {
            let mut no: BTreeSet<(Key, Key)> = BTreeSet::new();
            if let Some(refused) = refused {
                for pair in refused.try_iter()? {
                    let (name, k): (Bound<'_, PyAny>, Bound<'_, PyAny>) = pair?.extract()?;
                    no.insert((key_in(&name)?, key_in(&k)?));
                }
            }
            let d = py.detach(|| self.r.decide(&no));
            let place: std::collections::HashMap<&[u8], u32> = self
                .order
                .iter()
                .enumerate()
                .map(|(i, k)| (&k[..], i as u32))
                .collect();
            let taken = PyDict::new(py);
            for (name, by) in &d.writes {
                // Each source's keys taken, then whether that is all it returned.
                let mut taken_from: Vec<(&Source, &Key)> = by.iter().map(|(k, s)| (s, k)).collect();
                taken_from.sort_unstable();
                let (mut whole, parts) = (Vec::new(), PyList::empty(py));
                for run in taken_from.chunk_by(|a, b| a.0 == b.0) {
                    let src = run[0].0;
                    let (at, all) = match src {
                        Source::First(i) => (place[&i[..]] as i64, self.r.claimed(i, name)),
                        Source::Second(c) => (-1 - *c as i64, self.r.claimed_second(*c, name)),
                    };
                    if all == run.len() {
                        match src {
                            Source::First(_) => whole.extend_from_slice(&(at as u32).to_le_bytes()),
                            Source::Second(_) => parts.append((at, py.None()))?,
                        }
                    } else {
                        parts
                            .append((at, PyList::new(py, run.iter().map(|(_, k)| key(py, k)))?))?;
                    }
                }
                taken.set_item(key(py, name), (PyBytes::new(py, &whole), parts))?;
            }
            let removes = PyDict::new(py);
            for (name, ks) in &d.removes {
                removes.set_item(
                    key(py, name),
                    PyList::new(py, ks.iter().map(|k| key(py, k)))?,
                )?;
            }
            let failed = PyDict::new(py);
            for (k, o) in &d.outcomes {
                let none = py.None().into_bound(py);
                let (kind, why) = match o {
                    Outcome::Ok | Outcome::Removed => continue,
                    Outcome::Interrupted => ("interrupted", none),
                    Outcome::Held => ("held", none),
                    Outcome::Failed(why) => ("failed", why_of(py, why)?),
                };
                failed.set_item(key(py, k), (kind, why))?;
            }
            let groups = PyDict::new(py);
            for (name, by) in &d.groups {
                let g = PyDict::new(py);
                for (k, n) in by {
                    g.set_item(key(py, k), *n)?;
                }
                groups.set_item(key(py, name), g)?;
            }
            let out = PyDict::new(py);
            out.set_item("taken", taken)?;
            out.set_item("removes", removes)?;
            out.set_item("failed", failed)?;
            out.set_item("links", PyBytes::new(py, &d.links))?;
            out.set_item("groups", groups)?;
            let by = PyDict::new(py);
            for (k, cause) in &d.by {
                by.set_item(key(py, k), key(py, cause))?;
            }
            out.set_item("by", by)?;

            Ok(out)
        })
    }
}

impl LinksResolver {
    fn slot(&mut self, i: usize) -> PyResult<&mut Ran> {
        self.second
            .get_mut(i)
            .ok_or_else(|| PyValueError::new_err(format!("no round-2 call {i}")))
    }
}

fn why_of<'py>(py: Python<'py>, why: &Why) -> PyResult<Bound<'py, PyAny>> {
    Ok(match why {
        Why::Call => PyTuple::new(py, ["call"])?.into_any(),
        Why::Conflict {
            output,
            key: k,
            inputs,
        } => ("conflict", key(py, output), key(py, k), strs(py, inputs)?)
            .into_pyobject(py)?
            .into_any(),
        Why::Computing {
            output,
            key: k,
            call,
        } => ("computing", key(py, output), key(py, k), *call)
            .into_pyobject(py)?
            .into_any(),
        Why::Refused { output, key: k } => ("refused", key(py, output), key(py, k))
            .into_pyobject(py)?
            .into_any(),
        Why::Blocked { output, key: k, by } => {
            ("blocked", key(py, output), key(py, k), key(py, by))
                .into_pyobject(py)?
                .into_any()
        }
    })
}
