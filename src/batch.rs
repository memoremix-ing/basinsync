//! What clients' commands do in one event, each decided against what those before it do.
use crate::{
    commits,
    deltaflow::{Latest, Leases, Request, Row},
    event::{BlobRange, Command, FlowCommand, Marker, Place},
    feeds, flow_orders,
    lexidecimal::Viewpoint,
    store::{self, Read},
    turso,
};
use anyhow::{Context, Result, ensure};
use num_bigint::BigUint;
use std::collections::BTreeMap;

/// What a batch has to know of Flows as they are before it.
pub trait Before {
    /// Where a Flow's latest marker is.
    fn place(&self, flow: &str) -> Result<Place>;
    /// Where its own events end, or `None` if there is no such Flow.
    fn tail(&self, flow: &str) -> Result<Option<Row>>;
    fn is_branch(&self, flow: &str) -> Result<bool>;
    /// How strong a Flow was after one of its events that is no earlier than what its latest
    /// marker covers, or before the first, for zero.
    fn strength(&self, flow: &str, event: &BigUint) -> Result<Vec<u8>>;
}

/// Why a deltaflow is not accepted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    Accepted,
    /// There is no such Flow.
    Missing(String),
    /// Every named Flow's latest.
    Conflict(BTreeMap<String, Latest>),
}
/// Why a marker is not accepted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refusal {
    Viewpoint {
        next: Viewpoint,
    },
    /// The marker before it covers this.
    Less {
        covers: BigUint,
    },
    /// The Flow has no event after this for it to cover.
    More {
        latest: BigUint,
    },
    /// It relies on a lease that the Flow, being this strong at what it covers, has passed.
    Weak {
        strength: Vec<u8>,
    },
}

/// Commands accepted for one event.
#[derive(Default)]
pub struct Draft {
    places: BTreeMap<String, Place>,
    rows: BTreeMap<String, Row>,
    /// How strong each Flow that the commands append to was before them.
    strengths: BTreeMap<String, Vec<u8>>,
    commands: Vec<Command>,
}

impl Draft {
    fn place(&self, flow: &str, before: &impl Before) -> Result<Place> {
        (self.places.get(flow).cloned()).map_or_else(|| before.place(flow), Ok)
    }
    pub(crate) fn tail(&self, flow: &str, before: &impl Before) -> Result<Option<Row>> {
        if let Some(row) = self.rows.get(flow) {
            return Ok(Some(row.clone()));
        }
        // A commit before this one may have made it.
        let made = self.places.contains_key(flow).then(Row::default);
        Ok(before.tail(flow)?.or(made))
    }

    /// How strong a Flow is after an event that `before` or these commands have.
    fn strength(&self, flow: &str, event: &BigUint, before: &impl Before) -> Result<Vec<u8>> {
        // Without its first, the Flow is as strong as it was before them.
        let mut strength = match self.strengths.get(flow) {
            Some(strength) => strength.clone(),
            None => return before.strength(flow, event),
        };
        let requests = self.commands.iter().filter_map(|command| match command {
            Command::Deltaflow(request) => Some(request),
            Command::Commit(_) => None,
        });
        for (name, at, events) in requests.flat_map(Request::appends) {
            if name != flow {
                continue;
            }
            let mut milestone = at.milestone.clone();
            if *event < milestone {
                return before.strength(flow, event);
            }
            for appended in events {
                if milestone == *event {
                    return Ok(strength);
                }
                milestone += 1u8;
                strength = appended.strength.map_or(strength, <[u8]>::to_vec);
            }
        }
        Ok(strength)
    }

    /// Why a Flow's marker at `viewpoint` that covers `covers`, and relies on `leases`, cannot
    /// come next, if so.
    pub fn refuse(
        &self,
        flow: &str,
        viewpoint: &Viewpoint,
        (covers, leases): (&BigUint, Option<&Leases>),
        before: &impl Before,
    ) -> Result<Option<Refusal>> {
        let place = self.place(flow, before)?;
        let next = place.viewpoint.next();
        if *viewpoint != next {
            return Ok(Some(Refusal::Viewpoint { next }));
        }
        if *covers < place.covers {
            let covers = place.covers;
            return Ok(Some(Refusal::Less { covers }));
        }
        let tail = self.tail(flow, before)?.unwrap_or_default();
        // A branch's first marker stands for what the branch was made from, and no more.
        let latest = match place.viewpoint.is_none() && before.is_branch(flow)? {
            true => BigUint::ZERO,
            false => tail.at.milestone,
        };
        if *covers > latest {
            return Ok(Some(Refusal::More { latest }));
        }
        // Most are as strong as the Flow is by now, and so need no look at what it was.
        let Some(leases) = leases.filter(|leases| leases.min < tail.strength) else {
            return Ok(None);
        };
        let strength = self.strength(flow, covers, before)?;
        Ok((leases.min < strength).then_some(Refusal::Weak { strength }))
    }
    /// Accept a commit whose markers nothing refuses.
    pub fn commit(&mut self, command: FlowCommand, before: &impl Before) -> Result<()> {
        ensure!(!command.markers.is_empty(), "empty marker batch");
        for (flow, marker) in &command.markers {
            crate::event::valid_flow(flow)?;
            let viewpoint = marker.validate()?;
            let covers = marker.covers.parse()?;
            let relied = (&covers, marker.leases.as_ref());
            let refusal = self.refuse(flow, &viewpoint, relied, before)?;
            ensure!(
                refusal.is_none(),
                "Flow {flow:?} refuses a marker: {refusal:?}"
            );
            self.places
                .insert(flow.clone(), Place { viewpoint, covers });
        }
        self.commands.push(Command::Commit(command));
        Ok(())
    }
    /// Accept a deltaflow if every Flow it names is where it expects, and no stronger than
    /// it allows for.
    pub fn append(&mut self, request: Request, before: &impl Before) -> Result<Verdict> {
        let mut rows = BTreeMap::new();
        for flow in request.flows() {
            let Some(row) = self.tail(flow, before)? else {
                return Ok(Verdict::Missing(flow.clone()));
            };
            rows.insert(flow.clone(), row);
        }
        if let Some(latest) = request.conflict(&rows) {
            return Ok(Verdict::Conflict(latest));
        }
        for (flow, at, events) in request.appends() {
            let row = rows.get_mut(flow).expect("every named Flow was found");
            let strength = row.strength.clone();
            for event in events {
                row.append(event);
            }
            // A Flow that is only confirmed is not recorded.
            if row.at != *at {
                self.rows.insert(flow.clone(), row.clone());
                self.strengths.entry(flow.clone()).or_insert(strength);
            }
        }
        if request.writes() {
            self.commands.push(Command::Deltaflow(request));
        }
        Ok(Verdict::Accepted)
    }

    /// What to journal: deltaflows of null feeds alone append nothing.
    pub fn commands(&self) -> &[Command] {
        &self.commands
    }
    pub(crate) fn markers(&self) -> impl Iterator<Item = (&String, &Marker)> {
        let commits = self.commands.iter().filter_map(|command| match command {
            Command::Commit(commit) => Some(&commit.markers),
            Command::Deltaflow(_) => None,
        });
        commits.flatten()
    }
    /// The Flows that it appends to.
    pub(crate) fn appended(&self) -> impl Iterator<Item = &String> {
        self.rows.keys()
    }
    /// Change the rows as the event at `upstream` does, each of whose markers is where `ranges` has it.
    pub(crate) fn decide(
        &self,
        rows: &mut store::Draft<impl Read>,
        upstream: &BigUint,
        ranges: &[BlobRange],
        at: &str,
    ) -> Result<()> {
        commits::commit(rows, upstream, self.markers(), ranges, at)?;
        (self.rows.iter()).try_for_each(|(flow, row)| row.store(rows, flow))
    }
    /// What its deltaflows add to the feeds, if its commands start here in an event that
    /// starts at `coordinate`.
    pub(crate) fn entries(&self, coordinate: &BigUint, starts: &[usize]) -> Vec<feeds::Entry> {
        let commands = starts.iter().zip(&self.commands);
        let requests = commands.filter_map(|(start, command)| match command {
            Command::Deltaflow(request) => Some((*start, request)),
            Command::Commit(_) => None,
        });
        feeds::entries(coordinate, requests, &self.strengths)
    }

    /// One of commits alone, none of which may be refused.
    pub fn commits(commands: Vec<FlowCommand>, before: &impl Before) -> Result<Self> {
        Self::replay(commands.into_iter().map(Command::Commit).collect(), before)
    }
    /// Decide an event's commands again. None of them may be refused.
    pub(crate) fn replay(commands: Vec<Command>, before: &impl Before) -> Result<Self> {
        let mut draft = Self::default();
        for command in commands {
            match command {
                Command::Commit(command) => draft.commit(command, before)?,
                Command::Deltaflow(request) => {
                    ensure!(request.writes(), "journaled deltaflow appends nothing");
                    let verdict = draft.append(request, before)?;
                    ensure!(
                        verdict == Verdict::Accepted,
                        "journaled deltaflow does not follow its Flows: {verdict:?}"
                    );
                }
            }
        }
        Ok(draft)
    }
    /// Check that an edit did what these commands do.
    pub(crate) fn verify(&self, after: &turso::State) -> Result<()> {
        for (flow, place) in &self.places {
            let found = after.latest(flow)?;
            ensure!(
                found.as_ref() == Some(&place.viewpoint),
                "recovered Viewpoint mismatch"
            );
        }
        for (flow, row) in &self.rows {
            let found = Row::load(&after.rows(), flow)?;
            ensure!(
                found.as_ref() == Some(row),
                "recovered Flow {flow:?} disagrees with its deltaflow"
            );
        }
        Ok(())
    }
}

/// A version of `default.turso` on its own.
impl Before for turso::State {
    fn place(&self, flow: &str) -> Result<Place> {
        turso::State::place(self, flow)
    }
    fn tail(&self, flow: &str) -> Result<Option<Row>> {
        Row::load(&self.rows(), flow)
    }
    fn is_branch(&self, flow: &str) -> Result<bool> {
        let origin = turso::branching::origin(self.connection(), flow);
        Ok(origin.context("an unreadable origin")?.is_some())
    }
    fn strength(&self, flow: &str, event: &BigUint) -> Result<Vec<u8>> {
        flow_orders::strength_since(self.connection(), &Default::default(), flow, event)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::{
        checksum,
        deltaflow::{Append, Leases, Position, encode},
        envbuf, event,
        timeline::{Prepared, Stager, State},
    };
    use proptest::prelude::*;

    const FLOWS: [&str; 3] = ["a", "b", "c"];

    pub(crate) fn marker(viewpoint: &Viewpoint, covers: usize) -> Marker {
        Marker {
            leases: None,
            covers: covers.to_string(),
            viewpoint: viewpoint.decimal(),
            blob: vec![],
            sha384: event::digest(&[]),
            context: Default::default(),
            edges: Default::default(),
            verified: Default::default(),
        }
    }
    /// Give each of these Flows its first marker, which covers nothing.
    pub(crate) fn create(stager: &mut Stager, flows: &[&str]) -> Result<Prepared> {
        let first = marker(&Viewpoint::first(), 0);
        let markers = flows.iter().map(|flow| (flow.to_string(), first.clone()));
        let markers = markers.collect();
        stager.prepare(vec![FlowCommand { markers }])
    }

    /// What a request says it last saw of a Flow.
    #[derive(Clone, Copy, Debug)]
    enum Seen {
        Latest,
        /// The Milestone before the latest, or after none.
        OtherMilestone,
        /// Another client's event where the sender's own would be.
        OtherUpdate,
    }

    fn event(n: u32) -> Vec<u8> {
        let message = vec![n as u8; n as usize % 40];
        envbuf::nest(&envbuf::wrap(&message).unwrap()).unwrap()
    }
    /// Strengths in order, where one may begin another.
    fn level(n: u8) -> Vec<u8> {
        match n {
            0 => vec![],
            n if n % 2 == 0 => vec![n / 2],
            n => vec![n / 2, 0],
        }
    }

    #[derive(Clone, Default)]
    struct Flow {
        viewpoint: Viewpoint,
        covers: usize,
        events: Vec<Vec<u8>>,
        update: Vec<u8>,
        level: u8,
        /// What it was before each event.
        levels: Vec<u8>,
    }
    impl Flow {
        /// How strong it is after that many of its events.
        fn after(&self, events: usize) -> u8 {
            self.levels.get(events).copied().unwrap_or(self.level)
        }
        fn row(&self) -> Row {
            let bytes = self.events.concat();
            Row {
                at: Position {
                    milestone: self.events.len().into(),
                    update: self.update.clone(),
                },
                strength: level(self.level),
                coordinate: bytes.len().into(),
                crc32c: checksum::append(0, &bytes),
            }
        }
        fn latest(&self) -> Latest {
            let Row { at, strength, .. } = self.row();
            Latest { at, strength }
        }
    }
    type Model = BTreeMap<&'static str, Flow>;

    /// What a deltaflow gives for one Flow: what it saw, how many events it feeds, and by how
    /// much its strength and the weakest of its leases, if any, differ from the Flow's
    /// strength.
    type Fed = (Seen, u32, i8, Option<i8>);
    /// What a commit gives for one: a Viewpoint so far from the next, what of the Flow's
    /// events it covers, all it has or up to one more, and by how much the weakest of its
    /// leases, if any, differs from the Flow's strength there.
    type Marked = (i8, Option<prop::sample::Index>, Option<i8>);
    #[derive(Clone, Debug)]
    enum Asked {
        Feed(BTreeMap<usize, Fed>),
        Commit(BTreeMap<usize, Marked>),
    }
    fn asked() -> impl Strategy<Value = Asked> {
        let seen = prop_oneof![
            8 => Just(Seen::Latest),
            1 => Just(Seen::OtherMilestone),
            1 => Just(Seen::OtherUpdate),
        ];
        let level = |less| prop_oneof![4 => Just(0i8), 4 => 1..3i8, less => Just(-1i8)];
        let fed = (
            seen,
            0u32..4,
            level(1),
            prop::option::weighted(0.7, level(3)),
        );
        let marked = (
            prop_oneof![8 => Just(0i8), 1 => Just(1i8)],
            prop::option::of(any::<prop::sample::Index>()),
            prop::option::of(level(3)),
        );
        let flows = || 0..FLOWS.len();
        prop_oneof![
            3 => prop::collection::btree_map(flows(), fed, 1..=FLOWS.len()).prop_map(Asked::Feed),
            2 => prop::collection::btree_map(flows(), marked, 1..=2).prop_map(Asked::Commit),
        ]
    }

    /// Ask for a deltaflow of a draft, and check that the model and it agree.
    fn feed(
        draft: &mut Draft,
        before: &Stager,
        model: &mut Model,
        shape: BTreeMap<usize, Fed>,
        made: &mut u32,
    ) -> Result<()> {
        let mut appends = BTreeMap::new();
        let mut after = model.clone();
        let mut missing = None;
        let mut matches = true;
        for (index, (seen, count, strength, weakest)) in shape {
            let name = FLOWS[index];
            if !model.contains_key(name) {
                missing.get_or_insert(name);
            }
            let flow = after.entry(name).or_default();
            let mut at = flow.latest().at;
            match seen {
                Seen::Latest => {}
                Seen::OtherMilestone => {
                    at.milestone = match flow.events.len() {
                        0 | 1 => 2u8.into(),
                        n => BigUint::from(n - 1),
                    };
                    if flow.events.is_empty() {
                        at.update = b"other".to_vec();
                    }
                }
                Seen::OtherUpdate => {
                    at.milestone = at.milestone.max(1u8.into());
                    at.update = b"other".to_vec();
                }
            }
            let to = |by| flow.level.saturating_add_signed(by);
            let (strength, weakest) = (to(strength), weakest.map(to));
            matches &= matches!(seen, Seen::Latest)
                && flow.level <= strength
                && weakest.is_none_or(|weakest| count == 0 || flow.level <= weakest);
            let events: Vec<_> = (0..count)
                .map(|_| {
                    *made += 1;
                    event(*made)
                })
                .collect();
            let update = format!("update {made}").into_bytes();
            if count > 0 {
                flow.levels.extend(events.iter().map(|_| flow.level));
                flow.events.extend(events.iter().cloned());
                flow.update.clone_from(&update);
                flow.level = strength;
            }
            let leases = weakest.filter(|_| count > 0).map(|weakest| Leases {
                min: level(weakest),
                max: level(weakest + 1),
            });
            appends.insert(
                name.to_owned(),
                Append {
                    at,
                    update,
                    events,
                    leases,
                    strength: level(strength),
                },
            );
        }
        let verdict = draft.append(Request::decode(encode(&appends)?)?, before)?;
        let expected = if let Some(flow) = missing {
            Verdict::Missing(flow.into())
        } else if matches {
            *model = after;
            Verdict::Accepted
        } else {
            let latest = appends
                .keys()
                .map(|flow| (flow.clone(), model[flow.as_str()].latest()));
            Verdict::Conflict(latest.collect())
        };
        assert_eq!(verdict, expected);
        Ok(())
    }
    /// Ask for a commit of one.
    fn commit(
        draft: &mut Draft,
        before: &Stager,
        model: &mut Model,
        shape: BTreeMap<usize, Marked>,
    ) -> Result<()> {
        let mut markers = BTreeMap::new();
        let mut after = model.clone();
        let mut accepted = true;
        for (index, (by, covers, weakest)) in shape {
            let flow = after.entry(FLOWS[index]).or_default();
            let next = flow.viewpoint.next();
            let viewpoint = if by == 0 { next.clone() } else { next.next() };
            let all = flow.events.len();
            let covers = covers.map_or(all, |covers| covers.index(all + 2));
            let there = flow.after(covers);
            let weakest = weakest.map(|by| there.saturating_add_signed(by));
            let leases = weakest.map(|weakest| Leases {
                min: level(weakest),
                max: level(weakest + 1),
            });
            let relied = (&covers.into(), leases.as_ref());
            let refusal = draft.refuse(FLOWS[index], &viewpoint, relied, before)?;
            let expected = if viewpoint != next {
                Some(Refusal::Viewpoint { next })
            } else if covers < flow.covers {
                Some(Refusal::Less {
                    covers: flow.covers.into(),
                })
            } else if covers > flow.events.len() {
                Some(Refusal::More {
                    latest: flow.events.len().into(),
                })
            } else if weakest.is_some_and(|weakest| weakest < there) {
                Some(Refusal::Weak {
                    strength: level(there),
                })
            } else {
                None
            };
            assert_eq!(refusal, expected);
            accepted &= refusal.is_none();
            let marker = Marker {
                leases,
                ..marker(&viewpoint, covers)
            };
            markers.insert(FLOWS[index].to_owned(), marker);
            (flow.viewpoint, flow.covers) = (viewpoint, covers);
        }
        if accepted {
            draft.commit(FlowCommand { markers }, before)?;
            *model = after;
        }
        Ok(())
    }
    fn play(batches: Vec<Vec<Asked>>) -> Result<()> {
        let mut stager = State::default().into_stager();
        let mut follower = State::default();
        let mut model = Model::new();
        let mut made = 0;
        for batch in batches {
            let mut draft = Draft::default();
            for asked in batch {
                match asked {
                    Asked::Feed(shape) => feed(&mut draft, &stager, &mut model, shape, &mut made)?,
                    Asked::Commit(shape) => commit(&mut draft, &stager, &mut model, shape)?,
                }
            }
            if draft.commands().is_empty() {
                continue;
            }
            let prepared = stager.prepare_batch(&draft)?;
            let commands = event::decode_entry(prepared.bytes())?.commands;
            let commands: Vec<_> = commands.into_iter().map(|(_, command)| command).collect();
            assert_eq!(format!("{commands:?}"), format!("{:?}", draft.commands()));
            follower.apply_entry(prepared.milestone().clone(), prepared.bytes())?;
            assert_eq!(follower.prefix(), stager.prefix());
            for flow in FLOWS {
                let expected = model.get(flow);
                let place = expected.map_or_else(Place::default, |flow| Place {
                    viewpoint: flow.viewpoint.clone(),
                    covers: flow.covers.into(),
                });
                let row = expected.map(Flow::row);
                assert_eq!(
                    (follower.place(flow)?, follower.flow(flow)?),
                    (place.clone(), row.clone())
                );
                assert_eq!((stager.place(flow)?, stager.tail(flow)?), (place, row));
            }
        }
        Ok(())
    }
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(std::env::var("PROPTEST_CASES").ok().and_then(|c| c.parse().ok()).unwrap_or(32)))]
        /// Each command does all that it asks for or nothing, decided by what those before it
        /// did, whichever batches they fall into, and replay agrees at every prefix. None
        /// appends to a Flow that is stronger than it allows for, covers what isn't there, or
        /// relies on a lease weaker than the Flow is at what it covers.
        #[test]
        fn batches_are_decided_in_order_and_replay(
            covers in any::<prop::sample::Index>(),
            stronger in 1..3i8,
            weakest in prop::option::of(-1..=0i8),
            mut batches in prop::collection::vec(prop::collection::vec(asked(), 1..6), 1..12)
        ) {
            // One Flow is there from the start, so that more is asked of it, beginning with a
            // marker of what is before it in its batch.
            let opening = [
                Asked::Commit(BTreeMap::from([(0, (0, Some(covers), None))])),
                Asked::Feed(BTreeMap::from([(0, (Seen::Latest, 1, stronger, None))])),
                Asked::Commit(BTreeMap::from([(0, (0, None, weakest))])),
            ];
            batches[0].splice(..0, opening);
            play(batches).unwrap();
        }
    }

    /// Replay refuses an event whose edit does not do what its commands say.
    #[test]
    fn replay_checks_edits_against_their_commands() -> Result<()> {
        type Tamper = fn(&mut Row);
        let tampers: [(Option<Tamper>, bool); 5] = [
            (None, true),
            (Some(|row| row.at.milestone += 1u8), false),
            (Some(|row| row.at.update = b"other".to_vec()), false),
            (Some(|row| row.strength.push(0)), false),
            (Some(|row| row.coordinate += 8u8), false),
        ];
        for (tamper, valid) in tampers {
            let mut stager = State::default().into_stager();
            let created = create(&mut stager, &["a"])?;
            let append = Append {
                update: b"id".to_vec(),
                events: vec![event(1)],
                ..Default::default()
            };
            let request = Request::decode(encode(&BTreeMap::from([("a".into(), append)]))?)?;
            let mut draft = Draft::default();
            assert_eq!(draft.append(request, &stager)?, Verdict::Accepted);
            if let Some(tamper) = tamper {
                tamper(draft.rows.get_mut("a").unwrap());
            }
            let prepared = stager.prepare_batch(&draft)?;
            let mut replay = State::default();
            replay.apply_entry(1u8.into(), created.bytes())?;
            let applied = replay.apply_entry(2u8.into(), prepared.bytes());
            assert_eq!(applied.is_ok(), valid, "{applied:?}");
        }
        Ok(())
    }
}
