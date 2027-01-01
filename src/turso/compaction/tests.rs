//! What is left of Flows by commits, sweeps, branches, compactions and restarts, against a
//! model that only ever scans.
use super::{
    super::deep::{World, node},
    *,
};
use crate::{batch, branching::Refusal, cleanup, deltaflow::above, event, heap, timeline::State};
use proptest::prelude::*;
use std::collections::{BTreeMap, BTreeSet};

/// When to look for late uploads.
const LATER: &str = "9999-01-01T00:00:00Z";
/// Two that are made as any are, and then those that can only be branches.
const FLOWS: usize = 6;
const MADE: usize = 2;
fn name(n: usize) -> String {
    format!("f{n}")
}
fn at(n: usize) -> Viewpoint {
    Viewpoint::parse(&n.to_string()).unwrap()
}
/// Each is the least above the one before, from the empty one.
fn strength(level: u8) -> Vec<u8> {
    (0..level).fold(vec![], |strength, _| above(&strength))
}
fn leases((min, max): Band) -> Leases {
    Leases {
        min: strength(min),
        max: strength(max),
    }
}

/// The levels of the weakest and the strongest lease that something relies on.
type Band = (u8, u8);
fn join(bands: impl Iterator<Item = Band>) -> Option<Band> {
    bands.reduce(|a, b| (a.0.min(b.0), a.1.max(b.1)))
}

/// How much stronger an event makes its Flow, and the leases that it relies on, as how much
/// stronger the weakest is than the Flow was, and the strongest than that.
type Fed = (u8, Option<(u8, u8)>);
/// The same of the leases that a marker relies on, by the Flow's strength at what it covers.
/// The weakest may be weaker than that.
type Left = Option<(i8, u8)>;
#[derive(Clone, Copy, Debug)]
enum Covers {
    /// Any of the Flow's events, or one more.
    Any(prop::sample::Index),
    /// What the last marker does, or nothing, as only a branch's first may.
    Last,
    All,
}
#[derive(Clone, Debug)]
enum Step {
    Feed(usize, Vec<Fed>),
    /// Lease nodes at the strongest level that one of the events or markers relies on, or so
    /// far from the lowest there is, and stage them too or not.
    Lease {
        flow: usize,
        nodes: BTreeSet<u8>,
        relied: Option<prop::sample::Index>,
        by: i8,
        staged: bool,
    },
    /// Commit markers in one batch, the last of which retains what of `nodes` is retained.
    Commit {
        flow: usize,
        nodes: BTreeSet<u8>,
        markers: Vec<(Covers, Left)>,
    },
    Sweep(usize),
    Mark,
    /// Of an event of the source's, or one too many, or of its last.
    Branch {
        destination: usize,
        source: usize,
        milestone: Option<prop::sample::Index>,
    },
    /// Ask to compact a Flow to one of its Viewpoints, and perhaps take that back.
    Compact(usize, prop::sample::Index, bool),
    /// Take steps of a Flow's compaction, each a new round's if there is one or not.
    Round {
        flow: usize,
        steps: Vec<bool>,
        limit: usize,
    },
    Restart,
}

#[derive(Clone, Debug, Default)]
struct Flow {
    /// What each event leaves the Flow at, and the leases that it relies on.
    events: Vec<(u8, Option<Band>)>,
    /// What each marker covers, the leases that it relies on, and the nodes that it retains.
    covers: Vec<usize>,
    left: Vec<Option<Band>>,
    retained: Vec<BTreeSet<u8>>,
    /// Nodes, and the levels that each is leased at.
    told: BTreeSet<(u8, u8)>,
    /// The source and the Milestone of a branch.
    origin: Option<(usize, usize)>,
    /// The level before the first event.
    opening: u8,
    asked: usize,
    begun: usize,
    finished: usize,
    /// Leases below this may be gone.
    floor: u8,
    /// Viewpoints of the ranges that are kept.
    kept: BTreeSet<usize>,
    /// Viewpoints from which on, and until which, all is to be erased.
    erasing: BTreeSet<(usize, usize)>,
    /// The last round kept everything, so leases wait for the next erasure.
    waiting: bool,
}
impl Flow {
    /// Only its first marker ends a branch's lock.
    fn locks(&self) -> Option<(usize, usize)> {
        self.origin.filter(|_| self.covers.is_empty())
    }
    fn covers(&self, viewpoint: usize) -> usize {
        viewpoint.checked_sub(1).map_or(0, |n| self.covers[n])
    }
    /// The last marker that covers no more than that.
    fn base(&self, milestone: usize) -> usize {
        let before = self
            .covers
            .iter()
            .take_while(|covers| **covers <= milestone);
        before.count()
    }
    fn level(&self, events: usize) -> u8 {
        (events.checked_sub(1)).map_or(self.opening, |n| self.events[n].0)
    }
    /// The leases that the state at a marker and what comes after it, through an event, rely on.
    fn band(&self, base: usize, through: usize) -> Option<Band> {
        let left = base.checked_sub(1).and_then(|n| self.left[n]);
        let events = &self.events[self.covers(base)..through];
        join(
            left.into_iter()
                .chain(events.iter().filter_map(|(_, relies)| *relies)),
        )
    }
    /// Whether compaction has to leave what begins at a Viewpoint.
    fn needs(&self, viewpoint: usize) -> bool {
        viewpoint >= self.begun || self.kept.contains(&viewpoint)
    }
    /// Whether compaction has to leave the leases at a level: what a kept range has of them,
    /// others of it may be between.
    fn leases(&self, level: u8) -> bool {
        let mut kept = self.kept.iter();
        level >= self.floor
            || kept.any(|base| {
                let band = self.band(*base, self.covers(base + 1));
                band.is_some_and(|(min, max)| (min..=max).contains(&level))
            })
    }
    fn erases(&self, viewpoint: usize) -> bool {
        let mut erasing = self.erasing.iter();
        erasing.any(|(from, until)| (*from..*until).contains(&viewpoint))
    }
}
fn refused(markers: &[(usize, Option<Band>)], flow: &Flow) -> bool {
    let before = flow.covers.last().copied().unwrap_or(0);
    let first = flow.locks().is_some();
    markers[0].0 < before
        || !markers.is_sorted_by_key(|(covers, _)| *covers)
        || markers.last().unwrap().0 > flow.events.len()
        || first && markers[0].0 > 0
        || (markers.iter())
            .any(|(covers, left)| left.is_some_and(|(min, _)| min < flow.level(*covers)))
}

struct Model {
    world: World,
    flows: BTreeMap<usize, Flow>,
}
impl Model {
    fn new() -> Result<Self> {
        let mut world = World::new();
        for n in 0..MADE {
            world.open(&name(n))?;
        }
        let flows = (0..MADE).map(|n| (n, Flow::default())).collect();
        Ok(Self { world, flows })
    }
    fn live(&self, n: u8) -> Result<bool> {
        let row = self.world.db().heap_node(&node(0, n, &[]).id)?;
        Ok(row.is_some_and(|row| row.freed.is_empty()))
    }
    /// Milestones of the locks on a Flow, and the branches that have them.
    fn locks(&self, target: usize) -> BTreeSet<(usize, usize)> {
        let locks = self.flows.iter();
        let locks = locks.filter_map(|(id, flow)| Some((flow.locks()?, *id)));
        let locks = locks.filter(|((source, _), _)| *source == target);
        locks.map(|((_, milestone), id)| (milestone, id)).collect()
    }
    /// Where the ranges that locks keep begin.
    fn locked(&self, target: usize) -> BTreeSet<usize> {
        let locks = self.locks(target).into_iter();
        locks.map(|(at, _)| self.flows[&target].base(at)).collect()
    }

    fn feed(&mut self, id: usize, fed: &[Fed]) -> Result<()> {
        let Some(flow) = self.flows.get_mut(&id) else {
            return Ok(());
        };
        let mut deltas = vec![];
        for (by, relies) in fed {
            let level = flow.level(flow.events.len());
            let relies = relies.map(|(min, more)| (level + min, level + min + more));
            deltas.push((relies.map(leases), strength(level + by)));
            flow.events.push((level + by, relies));
        }
        self.world.feed(&name(id), deltas)
    }
    fn lease(
        &mut self,
        id: usize,
        nodes: &BTreeSet<u8>,
        (relied, by): (Option<prop::sample::Index>, i8),
        staged: bool,
    ) -> Result<()> {
        let flow = name(id);
        let known = self.flows.get(&id);
        let floor = known.map_or(0, |known| known.floor);
        let bands = known.map_or(vec![], |known| {
            let events = known.events.iter().map(|(_, relies)| *relies);
            events.chain(known.left.iter().copied()).collect()
        });
        let relied = relied.filter(|_| !bands.is_empty());
        let relied = relied.and_then(|relied| bands[relied.index(bands.len())]);
        let level = relied.map_or(floor.saturating_add_signed(by), |(_, max)| max);
        let mut request = heap::tests::held(
            heap::Retainer::Lease {
                flow: flow.clone(),
                strength: strength(level),
            },
            nodes.iter().map(|n| node(0, *n, &[])).collect(),
        );
        // One that is staged for makes the Flow.
        if staged && known.is_some() {
            let next = self.world.writer.expected(&flow)?;
            request.retainers.push(heap::tests::stage(&flow, next));
            for node in &mut request.nodes {
                node.as_mut().unwrap().roots.insert(1);
            }
        }
        let expected = match known {
            None => Some("flow_not_found"),
            Some(_) => (level < floor).then_some("lease_too_weak"),
        };
        let (prepared, outcome) = self.world.writer.prepare_heap(&request)?;
        let refusal = outcome.retainers.get(&0).map(|refusal| refusal.code);
        assert_eq!(refusal, expected);
        if let Some(prepared) = prepared {
            self.world.apply(prepared)?;
        }
        for (index, n) in nodes.iter().enumerate() {
            if outcome.results.contains_key(&index) {
                let flow = self.flows.get_mut(&id).unwrap();
                flow.told.insert((*n, level));
            } else {
                assert!(expected.is_some() || !self.live(*n)?);
            }
        }
        Ok(())
    }
    fn commit(
        &mut self,
        id: usize,
        nodes: &BTreeSet<u8>,
        markers: impl IntoIterator<Item = (Covers, Left)>,
    ) -> Result<()> {
        let Some(flow) = self.flows.get(&id) else {
            return Ok(());
        };
        let asked: Vec<_> = (markers.into_iter())
            .map(|(covers, left)| {
                let covers = match covers {
                    Covers::Any(covers) => covers.index(flow.events.len() + 2),
                    Covers::Last => flow.covers.last().copied().unwrap_or(0),
                    Covers::All => flow.events.len(),
                };
                let level = flow.level(covers.min(flow.events.len()));
                let left = left.map(|(by, more)| {
                    let min = level.saturating_add_signed(by);
                    (min, min + more)
                });
                (covers, left)
            })
            .collect();
        let refused = refused(&asked, flow);
        let mut verified = BTreeMap::new();
        let mut retained = BTreeSet::new();
        for n in nodes {
            if self.live(*n)? {
                retained.insert(*n);
                let id = node(0, *n, &[]).id;
                let row = self.world.db().heap_node(&id)?.unwrap();
                let child = heap::Child {
                    revision: row.revision,
                    length: row.length,
                    etag: "\"verified\"".into(),
                };
                verified.insert(id, child);
            }
        }
        let mut markers: Vec<_> = asked
            .iter()
            .zip(flow.covers.len() + 1..)
            .map(|((covers, left), viewpoint)| event::Marker {
                leases: left.map(leases),
                ..batch::tests::marker(&at(viewpoint), *covers)
            })
            .collect();
        let last = markers.last_mut().unwrap();
        last.edges = verified.keys().cloned().collect();
        last.verified = verified;
        let commands = markers.into_iter().map(|marker| event::FlowCommand {
            markers: [(name(id), marker)].into(),
        });
        let prefix = self.world.writer.prefix();
        let prepared = match self.world.writer.prepare(commands.collect()) {
            Ok(prepared) => prepared,
            Err(error) => {
                assert!(refused, "{id} {asked:?} {error:#}");
                assert_eq!(self.world.writer.prefix(), prefix);
                return Ok(());
            }
        };
        assert!(!refused, "{id} {asked:?}");
        self.world.apply(prepared)?;
        let flow = self.flows.get_mut(&id).unwrap();
        let lock = flow.locks();
        (flow.retained).resize(flow.covers.len() + asked.len() - 1, BTreeSet::new());
        flow.retained.push(retained);
        for (covers, left) in asked {
            flow.covers.push(covers);
            flow.left.push(left);
        }
        let Some((source, milestone)) = lock else {
            return Ok(());
        };
        // What that lock alone kept goes.
        let locked = self.locked(source);
        let source = self.flows.get_mut(&source).unwrap();
        let base = source.base(milestone);
        if !locked.contains(&base) && source.kept.remove(&base) {
            source.erasing.insert((base, base + 1));
        }
        Ok(())
    }
    fn branch(
        &mut self,
        (destination, source): (usize, usize),
        milestone: Option<usize>,
    ) -> Result<()> {
        let from = self.flows.get(&source);
        let last = from.map_or(0, |from| from.events.len());
        let command = crate::branching::Command {
            destination: name(destination),
            source: name(source),
            milestone: milestone.map(Into::into),
            at: cleanup::now()?,
        };
        let milestone = milestone.unwrap_or(last);
        let expected = match from {
            _ if self.flows.contains_key(&destination) => Err(Refusal::Exists),
            None => Err(Refusal::NoSource),
            Some(_) if milestone > last => Err(Refusal::TooHigh(last.into())),
            Some(from) => match from.needs(from.base(milestone)) {
                true => Ok(from.base(milestone)),
                false => Err(Refusal::Compacted),
            },
        };
        match self.world.writer.prepare_branch(&command)? {
            Ok((prepared, made)) => {
                assert_eq!(expected.clone().map(at), Ok(made.origin.base.unwrap()));
                let (from, base) = (from.unwrap(), expected.unwrap());
                // Above every lease that a reader of the source knows of, and as strong as that
                // is there, or by now if nothing remembers.
                let known = from.band(base, milestone).map_or(0, |(_, max)| max + 1);
                let erased = milestone > 0 && !from.needs(from.base(milestone - 1));
                let least = from.level(milestone).max(known);
                let mut levels = least..=least.max(if erased { from.floor } else { 0 });
                let opening = levels.find(|level| strength(*level) == made.strength);
                let flow = Flow {
                    origin: Some((source, milestone)),
                    opening: opening.context("begins at another strength")?,
                    ..Default::default()
                };
                self.flows.insert(destination, flow);
                self.world.apply(prepared)
            }
            Err(refusal) => {
                assert_eq!(expected, Err(refusal), "{command:?}");
                Ok(())
            }
        }
    }

    fn take(&mut self, id: usize, limit: usize, step: super::Step) -> Result<bool> {
        let command = Command {
            flow: name(id),
            step,
            at: cleanup::now()?,
            edge_limit: limit,
        };
        let prepared = self.world.writer.prepare_compaction(&command)?;
        let applied = prepared.is_some();
        if let Some(prepared) = prepared {
            self.world.apply(prepared)?;
        }
        Ok(applied)
    }
    fn compact(&mut self, id: usize, asked: prop::sample::Index) -> Result<()> {
        let count = self.flows.get(&id).map_or(0, |flow| flow.covers.len());
        if count == 0 {
            return Ok(());
        }
        self.ask(id, 1 + asked.index(count))
    }
    /// Ask for no more than what a round has begun for.
    fn take_back(&mut self, id: usize) -> Result<()> {
        match self.flows.get(&id).map_or(0, |flow| flow.begun) {
            0 => Ok(()),
            begun => self.ask(id, begun),
        }
    }
    fn ask(&mut self, id: usize, asked: usize) -> Result<()> {
        let step = super::Step::Ask {
            viewpoint: at(asked),
            recheck: LATER.into(),
        };
        let applied = self.take(id, 1, step)?;
        // One that a round has begun for takes back a later one that none has.
        let flow = self.flows.get_mut(&id).unwrap();
        let asked = asked.max(flow.begun);
        assert_eq!(applied, flow.asked != asked);
        flow.asked = asked;
        if applied && asked == flow.begun && flow.erasing.is_empty() {
            flow.finished = flow.begun;
        }
        Ok(())
    }
    /// No round begins while what it is for is still to be swept or marked.
    fn wait(&mut self, id: usize) -> Result<()> {
        let Some(asked) = self.flows.get(&id).map(|flow| flow.asked) else {
            return Ok(());
        };
        let rows = &self.world.db().rows();
        if asked > self.flows[&id].begun && unsettled(rows, &name(id), &at(asked))? {
            let begin = crate::compaction::begin(rows, &name(id), &at(asked), LATER.into())?;
            assert!(!self.take(id, 1, begin)?);
        }
        Ok(())
    }
    fn begin(&mut self, id: usize) -> Result<bool> {
        let kept = self.locked(id);
        let flow = &self.flows[&id];
        let (begun, asked) = (flow.begun, flow.asked);
        if asked == begun {
            return Ok(false);
        }
        let kept: Vec<_> = (kept.into_iter())
            .filter(|base| (begun..asked).contains(base))
            .collect();
        let rows = &self.world.db().rows();
        let step = crate::compaction::begin(rows, &name(id), &at(asked), LATER.into())?;
        let super::Step::Begin {
            viewpoint,
            floor,
            kept: ranges,
            recheck,
        } = step
        else {
            unreachable!()
        };
        let expected = kept.iter().map(|base| {
            let (after, through) = (flow.covers(*base), flow.covers(base + 1));
            Kept {
                viewpoint: at(*base),
                span: Span {
                    after: after.into(),
                    through: through.into(),
                },
                band: flow.band(*base, through).map(leases),
            }
        });
        assert!(ranges.iter().cloned().eq(expected), "{ranges:?}");
        if flow.covers(asked) > flow.covers(begun) {
            let floor = flow.level(flow.covers(asked));
            self.flows.get_mut(&id).unwrap().floor = floor;
        }
        assert_eq!(floor, strength(self.flows[&id].floor));
        let begin = |viewpoint: usize, kept: &[Kept]| super::Step::Begin {
            viewpoint: at(viewpoint),
            floor: floor.clone(),
            kept: kept.to_vec(),
            recheck: recheck.clone(),
        };
        // One that was made before another branch was, or for what is asked for no more, is
        // not taken.
        if let Some((_, others)) = ranges.split_first() {
            assert!(!self.take(id, 1, begin(asked, others))?);
        }
        assert!(!self.take(id, 1, begin(asked + 1, &ranges))?);
        assert_eq!(viewpoint, at(asked));
        assert!(self.take(id, 1, begin(asked, &ranges))?);
        let flow = self.flows.get_mut(&id).unwrap();
        let mut from = begun;
        for until in kept.iter().copied().chain([asked]) {
            if from < until {
                flow.erasing.insert((from, until));
            }
            from = until + 1;
        }
        flow.kept.extend(kept);
        flow.begun = asked;
        flow.waiting = flow.erasing.is_empty();
        if flow.waiting {
            flow.finished = asked;
        }
        Ok(true)
    }
    /// Whether something that the first erasure is to end is still there.
    fn left(&self, id: usize, (from, until): (usize, usize)) -> Result<bool> {
        let (flow, named) = (&self.flows[&id], name(id));
        for viewpoint in from.max(1)..until {
            if self.world.db().location(&named, &at(viewpoint))?.is_some() {
                return Ok(true);
            }
        }
        // The last one ends the leases.
        for (n, level) in flow.told.iter().filter(|_| flow.erasing.len() == 1) {
            let window = heap::leasing_window(&named, &strength(*level));
            if !flow.leases(*level) && self.world.db().heap_edge(&node(0, *n, &[]).id, &window)? {
                return Ok(true);
            }
        }
        Ok(false)
    }
    fn erase(&mut self, id: usize, limit: usize) -> Result<bool> {
        let Some(&(from, until)) = self.flows[&id].erasing.first() else {
            return Ok(false);
        };
        let done = || super::Step::Done {
            erasure: at(from),
            recheck: LATER.into(),
        };
        if self.left(id, (from, until))? {
            assert!(!self.take(id, limit, done())?, "{id} has more to erase");
        }
        let cut = || super::Step::Cut {
            erasure: at(from),
            // None has other events too.
            trimmed: vec![],
        };
        // Not while any event or marker is left that is to go.
        if self.take(id, limit, super::Step::Leases)? {
            return Ok(true);
        }
        let markers = super::Step::Markers {
            erasure: at(from),
            through: at(until - 1),
        };
        if self.take(id, limit, markers)? {
            assert!(!self.take(id, limit, cut())?, "{id} still had its events");
            return Ok(true);
        }
        if self.take(id, limit, cut())? {
            return Ok(true);
        }
        assert!(self.take(id, limit, done())?, "{id} is stuck");
        let flow = self.flows.get_mut(&id).unwrap();
        flow.erasing.pop_first();
        if flow.erasing.is_empty() {
            flow.waiting = false;
            flow.finished = flow.begun;
        }
        Ok(true)
    }
    /// Take whatever step applies, and tell whether any did.
    fn round(&mut self, id: usize, limit: usize, begin: bool) -> Result<bool> {
        if !self.flows.contains_key(&id) {
            return Ok(false);
        }
        if begin && self.begin(id)? || self.erase(id, limit)? || self.begin(id)? {
            return Ok(true);
        }
        let prioritized = LATER.into();
        self.take(id, limit, super::Step::Forget { prioritized })
    }
    fn step(&mut self, step: Step) -> Result<()> {
        match step {
            Step::Feed(id, fed) => self.feed(id, &fed)?,
            Step::Lease {
                flow,
                nodes,
                relied,
                by,
                staged,
            } => self.lease(flow, &nodes, (relied, by), staged)?,
            Step::Commit {
                flow,
                nodes,
                markers,
            } => self.commit(flow, &nodes, markers)?,
            Step::Sweep(limit) => {
                self.world.sweep(limit)?;
            }
            Step::Mark => self.world.mark()?,
            Step::Branch {
                destination,
                source,
                milestone,
            } => {
                let from = self.flows.get(&source);
                let count = 2 + from.map_or(0, |from| from.events.len());
                let milestone = milestone.map(|milestone| milestone.index(count));
                self.branch((destination, source), milestone)?;
            }
            Step::Compact(id, asked, back) => {
                self.compact(id, asked)?;
                if back {
                    self.check()?;
                    self.take_back(id)?;
                }
            }
            Step::Round { flow, steps, limit } => {
                self.wait(flow)?;
                self.world.settle()?;
                for begin in steps {
                    self.round(flow, limit, begin)?;
                    self.check()?;
                }
            }
            Step::Restart => self.world.restart()?,
        }
        self.check()
    }

    /// Follow a branch without a marker to what it was made from, as a client does.
    fn read(state: &State, branch: &str) -> Result<()> {
        let mut origin = state.origin(branch)?.context("no branch")?;
        loop {
            let base = origin.base.context("a branch without a lock")?;
            if !base.is_none() {
                let marker = state.location(&origin.source, &base)?;
                assert!(marker.unwrap().covers <= origin.milestone, "{branch}");
                return Ok(());
            }
            let Some(next) = state.origin(&origin.source)? else {
                return Ok(());
            };
            origin = next;
        }
    }
    fn check(&self) -> Result<()> {
        let state = &self.world.replay;
        let db = self.world.db();
        let mut busy = BTreeSet::new();
        for (&id, flow) in &self.flows {
            let named = name(id);
            let origin = flow.origin.map(|(source, milestone)| {
                let base = self.flows[&source].base(milestone);
                crate::branching::Origin {
                    source: name(source),
                    milestone: milestone.into(),
                    base: flow.locks().map(|_| at(base)),
                }
            });
            assert_eq!(state.origin(&named)?, origin);
            if flow.locks().is_some() {
                Self::read(state, &named)?;
            }
            let found = pages(|after| state.flow_locks(&named, after, 2))?;
            let found: Vec<_> = (found.into_iter())
                .map(|lock| (lock.milestone, lock.destination, lock.base))
                .collect();
            let locks = self.locks(id).into_iter();
            let locks = locks.map(|(m, id)| (m.into(), name(id), at(flow.base(m))));
            assert_eq!(found, locks.collect::<Vec<_>>());
            let progress = Progress {
                requested: at(flow.asked),
                viewpoint: at(flow.begun),
                finished: at(flow.finished),
                kept: flow.kept.len(),
            };
            assert_eq!(state.compaction(&named)?, progress);
            if flow.asked > flow.begun || !flow.erasing.is_empty() {
                busy.insert(named.clone());
            }
            self.check_history(id, flow)?;

            let peers = self.flows.iter().filter(|(peer, other)| {
                **peer != id
                    && other.origin.is_some()
                    && other.origin == flow.origin
                    && !other.covers.is_empty()
                    && other.needs(1)
            });
            // One is told only of those that it may read.
            let peers = peers.map(|(id, _)| name(*id)).filter(|id| id != "f3");
            let found = pages(|after| state.peers(&named, after, 2, |id| id != "f3"))?;
            assert_eq!(found, peers.collect::<Vec<_>>());
        }
        let due = due(&db.rows(), &cleanup::now()?, FLOWS, |_| true)?;
        assert_eq!(due.into_iter().collect::<BTreeSet<_>>(), busy);
        Ok(())
    }
    /// Markers, events and leases are there for as long as anything needs them, and gone once
    /// what was to be erased is.
    fn check_history(&self, id: usize, flow: &Flow) -> Result<()> {
        let db = self.world.db();
        let named = name(id);
        // What is relied on by whatever a read can still find.
        let mut relied = vec![];
        for viewpoint in 1..=flow.covers.len() {
            let found = db.location(&named, &at(viewpoint))?;
            relied.extend(flow.left[viewpoint - 1].filter(|_| found.is_some()));
            let covers = found.as_ref().map(|found| found.covers.clone());
            let needed = flow.needs(viewpoint);
            assert!(covers.is_none_or(|covers| covers == flow.covers(viewpoint).into()));
            assert!(found.is_some() || !needed, "marker {viewpoint} of {named}");
            assert!(needed || flow.erases(viewpoint) || found.is_none());
            let edge = heap::marker_retainer(&named, &at(viewpoint));
            for n in &flow.retained[viewpoint - 1] {
                let held = db.heap_edge(&node(0, *n, &[]).id, &edge)?;
                assert!(held || !needed);
                assert!(!held || found.is_some() && self.live(*n)?);
            }
        }
        for (n, (_, relies)) in flow.events.iter().enumerate() {
            let range = flow.base(n);
            let there = flow_orders::has_any(&db.rows(), &named, (&n.into(), &(n + 1).into()))?;
            assert!(there || !flow.needs(range), "event {} of {named}", n + 1);
            assert!(flow.needs(range) || flow.erases(range) || !there);
            relied.extend(relies.filter(|_| there));
        }
        for (n, level) in &flow.told {
            let window = heap::leasing_window(&named, &strength(*level));
            let held = db.heap_edge(&node(0, *n, &[]).id, &window)?;
            assert!(!held || self.live(*n)?);
            let mut relied = relied.iter();
            let needed =
                *level >= flow.floor || relied.any(|(min, max)| (min..=max).contains(&level));
            assert!(held || !needed, "lease {level} of {named}");
            let erased = flow.erasing.is_empty() && !flow.waiting;
            assert!(needed || flow.leases(*level) || !erased || !held);
        }
        Ok(())
    }
    /// Once every branch has a marker, all that compaction was asked to erase is gone, and
    /// no node is left that nothing retains.
    fn finish(mut self) -> Result<()> {
        for id in self.flows.keys().copied().collect::<Vec<_>>() {
            self.commit(id, &BTreeSet::new(), [(Covers::Last, None)])?;
            self.check()?;
        }
        self.world.settle()?;
        for id in self.flows.keys().copied().collect::<Vec<_>>() {
            for left in (0..200).rev() {
                if !self.round(id, 1, false)? {
                    break;
                }
                assert!(left > 0, "rounds never end");
            }
            let flow = &self.flows[&id];
            assert!(flow.kept.is_empty() && flow.erasing.is_empty());
            assert_eq!((flow.asked, flow.finished), (flow.begun, flow.begun));
        }
        self.check()?;
        self.world.settle()?;
        let conn = self.world.db().connection();
        let staged = "SELECT retainer FROM userspace_edges WHERE retainer>='_a_' AND retainer<'_b'";
        assert_eq!(strings(conn, staged, &[])?, <[String; 0]>::default());
        let tasks = "SELECT flow FROM compaction_tasks UNION SELECT flow FROM erasure_tasks";
        assert_eq!(strings(conn, tasks, &[])?, <[String; 0]>::default());
        for n in 0..8 {
            let retained = self.flows.values().any(|flow| {
                let mut leased = flow.told.iter();
                let mut marked = flow.retained.iter().skip(flow.begun.saturating_sub(1));
                leased.any(|(m, level)| *m == n && *level >= flow.floor)
                    || marked.any(|nodes| nodes.contains(&n))
            });
            assert_eq!(self.live(n)?, retained, "node {n}");
        }
        Ok(())
    }
}
/// All that there is, a page at a time.
fn pages<T>(page: impl Fn(Option<&str>) -> Result<crate::branching::Page<T>>) -> Result<Vec<T>> {
    let (mut found, mut after) = (vec![], None::<String>);
    loop {
        let page = page(after.as_deref())?;
        assert!(page.found.len() == 2 || page.next.is_none());
        found.extend(page.found);
        after = page.next;
        if after.is_none() {
            return Ok(found);
        }
    }
}

fn fed() -> impl Strategy<Value = Vec<Fed>> {
    let relies = prop::option::weighted(0.7, (0..3u8, 0..3u8));
    prop::collection::vec((0..4u8, relies), 1..4)
}
/// Few are too weak.
fn left() -> impl Strategy<Value = Left> {
    let by = prop_oneof![1 => Just(-1i8), 9 => 0..3i8];
    prop::option::of((by, 0..3u8))
}
fn commit(flow: impl Strategy<Value = usize>) -> impl Strategy<Value = Step> {
    let markers = prop::collection::vec((any::<prop::sample::Index>(), left()), 1..4);
    let nodes = prop::collection::btree_set(0..8u8, 0..4);
    (flow, nodes, markers, 0..5u8).prop_map(|(flow, nodes, mut markers, sorted)| {
        // Most are in order.
        if sorted > 0 {
            markers.sort_by_key(|(covers, _)| covers.index(usize::MAX));
        }
        let markers = markers.into_iter();
        Step::Commit {
            flow,
            nodes,
            markers: markers.map(|(at, left)| (Covers::Any(at), left)).collect(),
        }
    })
}
/// A branch's first marker.
fn stand_in(flow: impl Strategy<Value = usize>) -> impl Strategy<Value = Step> {
    (flow, left()).prop_map(|(flow, left)| Step::Commit {
        flow,
        nodes: BTreeSet::new(),
        markers: vec![(Covers::Last, left)],
    })
}
fn branch(source: impl Strategy<Value = usize>) -> impl Strategy<Value = Step> {
    let milestone = prop::option::weighted(0.8, any::<prop::sample::Index>());
    (MADE..FLOWS, source, milestone).prop_map(|(destination, source, milestone)| Step::Branch {
        destination,
        source,
        milestone,
    })
}
fn lease(flow: impl Strategy<Value = usize>) -> impl Strategy<Value = Step> {
    let nodes = prop::collection::btree_set(0..8u8, 0..4);
    let relied = any::<Option<prop::sample::Index>>();
    (flow, nodes, relied, -1..4i8, any::<bool>()).prop_map(|(flow, nodes, relied, by, staged)| {
        Step::Lease {
            flow,
            nodes,
            relied,
            by,
            staged,
        }
    })
}
fn round(flow: impl Strategy<Value = usize>) -> impl Strategy<Value = Step> {
    let steps = prop::collection::vec(any::<bool>(), 1..8);
    (flow, steps, 1..4usize).prop_map(|(flow, steps, limit)| Step::Round { flow, steps, limit })
}
fn compact(flow: impl Strategy<Value = usize>) -> impl Strategy<Value = Step> {
    (flow, any::<prop::sample::Index>(), any::<bool>())
        .prop_map(|(id, asked, back)| Step::Compact(id, asked, back))
}
fn step() -> impl Strategy<Value = Step> {
    // Most is done to one of them.
    let flow = || prop_oneof![3 => Just(0), 2 => 0..FLOWS];
    prop_oneof![
        3 => (flow(), fed()).prop_map(|(id, fed)| Step::Feed(id, fed)),
        4 => lease(flow()),
        4 => commit(flow()),
        2 => stand_in(MADE..FLOWS),
        2 => (1..4usize).prop_map(Step::Sweep),
        1 => Just(Step::Mark),
        4 => branch(flow()),
        3 => compact(flow()),
        6 => round(flow()),
        1 => Just(Step::Restart),
    ]
}
/// The beginning of a case: one with a history, some leases and branches of it, a round, and
/// another request that may come before that ends.
fn opening() -> impl Strategy<Value = Vec<Step>> {
    let history = (fed(), fed(), commit(Just(0)), fed(), commit(Just(0)));
    let history = history.prop_map(|(a, b, c, d, e)| {
        let feed = |fed| Step::Feed(0, fed);
        vec![feed(a), feed(b), c, feed(d), e]
    });
    let leases = prop::collection::vec(lease(Just(0)), 0..4);
    let branches = prop::collection::vec(branch(Just(0)), 0..4);
    let rounds = (
        compact(Just(0)),
        round(Just(0)),
        any::<prop::sample::Index>(),
    );
    let rounds = rounds.prop_map(|(compact, round, later)| {
        vec![
            compact,
            round.clone(),
            Step::Compact(0, later, false),
            round,
        ]
    });
    (history, leases, branches, rounds).prop_map(|(a, b, c, d)| [a, b, c, d].concat())
}
/// A request that comes during a round has one of its own as soon as that ends. A marker
/// stays until an event has released the last of the nodes that it retains.
#[test]
fn a_later_request_follows_a_round() -> Result<()> {
    let mut model = Model::new()?;
    model.lease(0, &[1, 2].into(), (None, 0), false)?;
    for nodes in [[1, 2].into(), BTreeSet::new()] {
        model.feed(0, &[(1, None)])?;
        model.commit(0, &nodes, [(Covers::All, None)])?;
    }
    model.world.settle()?;
    model.ask(0, 1)?;
    assert!(model.begin(0)?);
    model.ask(0, 2)?;
    while model.erase(0, 1)? {
        model.check()?;
    }
    model.finish()
}
/// Events that no marker comes before keep their leases until they are gone.
#[test]
fn leases_wait_for_the_events_that_rely_on_them() -> Result<()> {
    let mut model = Model::new()?;
    model.lease(0, &[1].into(), (None, 0), false)?;
    model.feed(0, &[(1, Some((0, 0)))])?;
    model.commit(0, &BTreeSet::new(), [(Covers::All, None)])?;
    model.world.settle()?;
    model.ask(0, 1)?;
    while model.round(0, 1, false)? {
        model.check()?;
    }
    model.finish()
}
/// Markers go after the events that they cover, and what they leave to leases after them.
#[test]
fn leases_wait_for_the_markers_that_rely_on_them() -> Result<()> {
    let mut model = Model::new()?;
    model.lease(0, &[1].into(), (None, 0), false)?;
    model.commit(0, &BTreeSet::new(), [(Covers::All, Some((0, 0)))])?;
    model.feed(0, &[(1, None)])?;
    model.commit(0, &BTreeSet::new(), [(Covers::All, None)])?;
    model.world.settle()?;
    model.ask(0, 2)?;
    while model.round(0, 1, false)? {
        model.check()?;
    }
    model.finish()
}
/// Each round ends the leases weaker than its Flow was by the marker that stays, a later one more
/// than the first.
#[test]
fn every_round_ends_leases() -> Result<()> {
    let mut model = Model::new()?;
    for (n, by) in (1..4).zip(0..) {
        model.lease(0, &[n].into(), (None, by), false)?;
    }
    for round in 1..=2 {
        model.feed(0, &[(1, None)])?;
        model.commit(0, &BTreeSet::new(), [(Covers::All, None)])?;
        model.world.settle()?;
        model.ask(0, round)?;
        while model.round(0, 1, false)? {
            model.check()?;
        }
        model.world.settle()?;
        for n in 1..4 {
            assert_eq!(
                model.live(n)?,
                usize::from(n) > round,
                "node {n}, round {round}"
            );
        }
    }
    model.finish()
}
/// Of the leases weaker than its Flow is by now, a kept range has those from the weakest that
/// its events rely on to the strongest.
#[test]
fn a_kept_range_has_its_leases() -> Result<()> {
    let mut model = Model::new()?;
    for (n, by) in (1..5).zip(0..) {
        model.lease(0, &[n].into(), (None, by), false)?;
    }
    for fed in [(4, Some((1, 1))), (1, None)] {
        model.feed(0, &[fed])?;
        model.commit(0, &BTreeSet::new(), [(Covers::All, None)])?;
    }
    model.branch((MADE, 0), Some(0))?;
    model.world.settle()?;
    model.ask(0, 2)?;
    while model.round(0, 1, false)? {
        model.check()?;
    }
    model.world.settle()?;
    for (n, leased) in (1..).zip([false, true, true, false]) {
        assert_eq!(model.live(n)?, leased, "node {n}");
    }
    model.finish()
}
/// Two branches begin in a range, and it is kept until both have markers of their own. One that
/// is compacted past its first marker is no longer told of to the other.
#[test]
fn a_range_is_kept_for_each_of_its_branches() -> Result<()> {
    let mut model = Model::new()?;
    model.feed(0, &[(0, None)])?;
    model.commit(0, &BTreeSet::new(), [(Covers::All, None)])?;
    for branch in [MADE, MADE + 1] {
        model.branch((branch, 0), None)?;
    }
    model.feed(0, &[(0, None)])?;
    model.commit(0, &BTreeSet::new(), [(Covers::All, None)])?;
    model.world.settle()?;
    model.ask(0, 2)?;
    for branch in [MADE, MADE + 1] {
        while model.round(0, 1, false)? {
            model.check()?;
        }
        model.commit(branch, &BTreeSet::new(), [(Covers::Last, None)])?;
        model.check()?;
    }
    model.feed(MADE, &[(0, None)])?;
    model.commit(MADE, &BTreeSet::new(), [(Covers::All, None)])?;
    model.world.settle()?;
    model.ask(MADE, 2)?;
    while model.round(MADE, 1, false)? {
        model.check()?;
    }
    model.finish()
}
/// A marker leaves a node to a lease, and a branch begins there. The Flow goes on until it is
/// stronger than that lease, and is compacted. No event that the branch has kept relies on the
/// lease, but the state it begins from does.
#[test]
fn a_kept_marker_has_the_leases_that_it_relies_on() -> Result<()> {
    let mut model = Model::new()?;
    model.lease(0, &[1].into(), (None, 1), false)?;
    model.feed(0, &[(0, Some((1, 0)))])?;
    model.commit(0, &BTreeSet::new(), [(Covers::All, Some((1, 0)))])?;
    model.branch((MADE, 0), None)?;
    assert_eq!(model.flows[&MADE].opening, 2);
    model.feed(0, &[(3, None)])?;
    model.commit(0, &[1].into(), [(Covers::All, None)])?;
    model.commit(0, &BTreeSet::new(), [(Covers::All, None)])?;
    model.world.settle()?;
    model.ask(0, 3)?;
    while model.round(0, 1, false)? {
        model.check()?;
    }
    model.world.settle()?;
    assert!(model.live(1)?, "the branch still needs it");
    model.commit(MADE, &BTreeSet::new(), [(Covers::Last, None)])?;
    model.finish()
}
proptest! {
    #![proptest_config(ProptestConfig::with_cases(std::env::var("PROPTEST_CASES").ok().and_then(|c| c.parse().ok()).unwrap_or(32)))]
    /// Compaction lets go of all that comes before a marker but what branches without one of
    /// their own need, and of that too once they have theirs. Nothing else ends a lease or
    /// takes a marker or an event, and no branch is made from what may be gone.
    #[test]
    fn compaction_leaves_what_branches_need_and_no_more(
        opening in opening(),
        steps in prop::collection::vec(step(), 1..32),
    ) {
        let run = || {
            let mut model = Model::new()?;
            for step in opening.into_iter().chain(steps) {
                model.step(step)?;
            }
            model.finish()
        };
        run().unwrap();
    }
}
