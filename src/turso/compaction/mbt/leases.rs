//! `specs/leases_server.qnt`. BulkOrders are in S3, as those of two events are shortened between
//! them.
use super::{super::super::deep::node, *};
use crate::{deltaflow::Row, heap};

const NODES: std::ops::RangeInclusive<i64> = 1..=3;
const STRENGTHS: std::ops::RangeInclusive<i64> = 0..=3;

/// The spec's leases of a delta or a marker: none if `lo` is above `hi`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct Band {
    lo: i64,
    hi: i64,
}
impl Band {
    const NONE: Self = Self { lo: 1, hi: 0 };
    fn leases(self) -> Option<Leases> {
        (self.lo <= self.hi).then(|| Leases {
            min: strength(self.lo),
            max: strength(self.hi),
        })
    }
    fn of(leases: Option<Leases>) -> Self {
        leases.map_or(Self::NONE, |leases| Self {
            lo: level(&leases.min),
            hi: level(&leases.max),
        })
    }
}
/// Each is the least above the one before, from the empty one.
fn strength(level: i64) -> Vec<u8> {
    vec![0; level as usize]
}
fn level(strength: &[u8]) -> i64 {
    assert!(strength.iter().all(|byte| *byte == 0));
    strength.len() as i64
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Event {
    leases: Band,
    strength: i64,
}
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Marker {
    roots: BTreeSet<i64>,
    leases: Band,
    covers: i64,
}
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct Lease {
    node: i64,
    strength: i64,
}
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct Left {
    over: Range,
    band: Band,
}
/// The spec's observable variables.
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Leased {
    events: Vec<Event>,
    markers: Vec<Marker>,
    leases: BTreeSet<Lease>,
    freed: BTreeSet<i64>,
    floor: i64,
    target: i64,
    locks: BTreeSet<i64>,
    kept: BTreeSet<Left>,
    tasks: BTreeSet<Range>,
    erased: BTreeSet<i64>,
    retired: BTreeSet<i64>,
}

struct LeasesDriver {
    world: World,
    /// Those that the spec numbers, in the server's order.
    nodes: BTreeMap<i64, heap::Node>,
    /// What was published. The server's own are compared for as long as it has them.
    events: Vec<Event>,
    markers: Vec<Marker>,
    locks: Locks,
}
impl LeasesDriver {
    fn new() -> Result<Self> {
        let mut nodes: Vec<_> = (1..=3).map(|n| node(0, n, &[])).collect();
        nodes.sort_by(|a, b| a.id.cmp(&b.id));
        let mut world = World::new();
        world.store = Some(Store::new());
        world.open(FLOW)?;
        Ok(Self {
            world,
            nodes: NODES.zip(nodes).collect(),
            events: vec![],
            markers: vec![],
            locks: Locks::default(),
        })
    }
    fn conn(&self) -> &Arc<Connection> {
        self.world.db().connection()
    }

    /// Whether the server leases it.
    fn reserve(&mut self, n: i64, s: i64) -> Result<bool> {
        let (flow, strength) = (FLOW.into(), strength(s));
        let lease = heap::Retainer::Lease { flow, strength };
        let request = heap::tests::held(lease, vec![self.nodes[&n].clone()]);
        let (prepared, outcome) = self.world.writer.prepare_heap(&request)?;
        if let Some(prepared) = prepared {
            self.world.apply(prepared)?;
        }
        Ok(outcome.results.contains_key(&0))
    }
    /// Whether the server appends a delta of so many events.
    fn deliver(&mut self, count: usize, band: Band, s: i64) -> Result<bool> {
        let before = self.events.last().map_or(0, |event| event.strength);
        let delta = Append {
            events: vec![World::event()?; count],
            leases: band.leases(),
            strength: strength(s),
            ..Default::default()
        };
        if !self.world.deliver(FLOW, vec![delta])? {
            return Ok(false);
        }
        // The last one makes the Flow stronger.
        self.events.extend((1..=count).map(|n| Event {
            leases: band,
            strength: if n == count { s } else { before },
        }));
        Ok(true)
    }
    /// Whether the server takes a marker.
    fn commit(&mut self, roots: BTreeSet<i64>, leases: Band, covers: i64) -> Result<bool> {
        let edges: BTreeSet<_> = (roots.iter().map(|n| self.nodes[n].id.clone())).collect();
        let mut proofs = heap::Proofs::new();
        let writer = &mut self.world.writer;
        writer.inspect_children(&edges, &mut proofs)?;
        for child in proofs.values_mut().flatten() {
            child.etag = "\"verified\"".into();
        }
        if (writer.check_children(&edges, &Default::default(), &proofs)?).is_some() {
            return Ok(false);
        }
        let verified = proofs.into_iter().map(|(id, child)| (id, child.unwrap()));
        let marker = event::Marker {
            leases: leases.leases(),
            edges,
            verified: verified.collect(),
            ..batch::tests::marker(&writer.expected(FLOW)?, covers.try_into()?)
        };
        let accepted = self.world.publish(FLOW, marker)?;
        if accepted {
            self.markers.push(Marker {
                roots,
                leases,
                covers,
            });
        }
        Ok(accepted)
    }

    fn begin(&mut self, through: i64) -> Done {
        self.world.ask(FLOW, through)?;
        let viewpoint = at(through);
        let begin = |this: &Self| compaction::begin(this.conn(), FLOW, &viewpoint, LATER.into());
        if unsettled(self.conn(), FLOW, &viewpoint)? {
            let early = begin(self)?;
            refused(self.world.take(FLOW, 1, early)?)?;
            self.world.settle()?;
        }
        let step = begin(self)?;
        self.world.must(FLOW, step)
    }
    fn erase(&mut self, r: &Range) -> Done {
        let erasure = self.world.task(FLOW, r)?;
        let store = self.world.store.as_ref().unwrap();
        let snapshot = self.world.snapshot.as_ref().unwrap();
        let revision = self.world.revision(FLOW)?;
        let trim = compaction::trim(&store.bucket, snapshot, (FLOW, &revision), &erasure);
        let step = store.runtime.block_on(trim)?;
        (self.world).must(FLOW, step.context("nothing to let go of")?)
    }
    fn retire(&mut self, r: &Range) -> Result<bool> {
        let about = self.world.task(FLOW, r)?;
        let through = erasure::markers(&Rows::of(self.conn().clone()), FLOW, &about, 1)?;
        let through = through.into_iter().next().context("no marker is left")?;
        // An event may release no more than one edge, so a marker with more takes some.
        let mut steps = 0;
        while self.world.db().location(FLOW, &through)?.is_some() {
            let (erasure, through) = (about.viewpoint.clone(), through.clone());
            let step = Step::Markers { erasure, through };
            if !self.world.take(FLOW, 1, step)? {
                ensure!(steps == 0, "a marker is only half retired");
                return Ok(false);
            }
            steps += 1;
        }
        Ok(true)
    }
    fn finish(&mut self, r: &Range) -> Result<bool> {
        let (erasure, recheck) = (at(r.first), LATER.into());
        self.world.take(FLOW, 1, Step::Done { erasure, recheck })
    }

    /// Three events with a lease each, a marker for each but perhaps the second, and a lock.
    fn start_locked(&mut self, second: i64) -> Done {
        *self = Self::new()?;
        for n in NODES {
            let (lo, hi) = (n - 1, n - 1);
            ensure!(self.reserve(n, n - 1)? && self.deliver(1, Band { lo, hi }, n)?);
        }
        for covers in [1, second, 3] {
            ensure!(self.commit(BTreeSet::new(), Band::NONE, covers)?);
        }
        ensure!(self.locks.lock(&mut self.world, 1)?);
        Ok(())
    }
    /// An event and a marker that rely on one lease, a stronger event, and a lock on the first.
    fn start_left(&mut self) -> Done {
        *self = Self::new()?;
        let weakest = Band { lo: 0, hi: 0 };
        ensure!(self.reserve(1, 0)?);
        ensure!(self.deliver(1, weakest, 0)? && self.deliver(1, Band::NONE, 2)?);
        ensure!(self.commit(BTreeSet::new(), weakest, 1)?);
        ensure!(self.commit(BTreeSet::new(), Band::NONE, 2)?);
        ensure!(self.locks.lock(&mut self.world, 1)?);
        Ok(())
    }
}

impl Driver for LeasesDriver {
    type State = Leased;

    fn step(&mut self, step: &Taken) -> Done {
        switch!(step {
            init => *self = Self::new()?,
            start_locked(second: i64) => self.start_locked(second)?,
            start_left => self.start_left()?,
            reserve(n: i64, s: i64) => ensure!(self.reserve(n, s)?, "no lease"),
            refuseReserve(n: i64, s: i64) => refused(self.reserve(n, s)?)?,
            deliver(count: i64, band: Band, strength: i64) => {
                ensure!(self.deliver(count as usize, band, strength)?, "no delta");
            },
            refuseDeliver(count: i64, band: Band, strength: i64) => {
                refused(self.deliver(count as usize, band, strength)?)?;
            },
            commit(roots: BTreeSet<i64>, band: Band, covers: i64) => {
                ensure!(self.commit(roots, band, covers)?, "no marker");
            },
            refuseCommit(roots: BTreeSet<i64>, band: Band, covers: i64) => {
                refused(self.commit(roots, band, covers)?)?;
            },
            serverLock(m: i64) => ensure!(self.locks.lock(&mut self.world, m)?, "no branch"),
            refuseLock(m: i64) => refused(self.locks.lock(&mut self.world, m)?)?,
            unlock(m: i64) => self.locks.unlock(&mut self.world, m)?,
            begin(through: i64) => self.begin(through)?,
            serverErase(r: Range) => self.erase(&r)?,
            serverRetire(r: Range) => ensure!(self.retire(&r)?, "a marker stays"),
            refuseRetire(r: Range) => refused(self.retire(&r)?)?,
            serverRelease => self.world.must(FLOW, Step::Leases)?,
            refuseRelease => refused(self.world.take(FLOW, 1, Step::Leases)?)?,
            finish(r: Range) => ensure!(self.finish(&r)?, "a task has more to do"),
            refuseFinish(r: Range) => refused(self.finish(&r)?)?,
        })
    }
}

impl SpecState<LeasesDriver> for Leased {
    fn from_driver(driver: &LeasesDriver) -> Result<Self> {
        let world = &driver.world;
        let (db, conn) = (world.db(), driver.conn());
        let count = Row::load(&Rows::of(conn.clone()), FLOW)?
            .context("no Flow")?
            .at
            .milestone;
        ensure!(int(&count)? == driver.events.len() as i64, "{count} events");
        let mut events = driver.events.clone();
        let mut erased = BTreeSet::new();
        for (n, event) in (1u32..).zip(&mut events) {
            let (after, through) = (BigUint::from(n - 1), BigUint::from(n));
            if flow_orders::has_any(&Rows::of(conn.clone()), FLOW, (&after, &through))? {
                event.leases = Band::of(flow_orders::band(
                    &Rows::of(conn.clone()),
                    FLOW,
                    &after,
                    &through,
                )?);
                event.strength = level(&flow_orders::strength_at(
                    &Rows::of(conn.clone()),
                    FLOW,
                    &through,
                )?);
            } else {
                erased.insert(n.into());
            }
        }

        let latest = db.latest(FLOW)?.unwrap_or_default();
        ensure!(small(&latest)? == driver.markers.len() as i64, "{latest:?}");
        let mut markers = driver.markers.clone();
        let mut retired = BTreeSet::new();
        for (viewpoint, marker) in (1..).zip(&mut markers) {
            let held = db.heap_children(&heap::marker_retainer(FLOW, &at(viewpoint)))?;
            let roots = driver
                .nodes
                .iter()
                .filter(|(_, node)| held.contains(&node.id));
            let roots: BTreeSet<_> = roots.map(|(n, _)| *n).collect();
            if let Some(place) = db.location(FLOW, &at(viewpoint))? {
                *marker = Marker {
                    roots,
                    leases: Band::of(place.leases),
                    covers: int(&place.covers)?,
                };
            } else {
                ensure!(roots.is_empty(), "a retired marker holds {roots:?}");
                retired.insert(viewpoint);
            }
        }

        let (mut leases, mut freed) = (BTreeSet::new(), BTreeSet::new());
        for (&n, node) in &driver.nodes {
            for s in STRENGTHS {
                if db.heap_edge(&node.id, &heap::leasing_window(FLOW, &strength(s)))? {
                    leases.insert(Lease {
                        node: n,
                        strength: s,
                    });
                }
            }
            if db
                .heap_node(&node.id)?
                .is_some_and(|row| !row.freed.is_empty())
            {
                freed.insert(n);
            }
        }
        let kept = world.kept(FLOW)?.into_iter().map(|(over, band)| {
            let band = Band::of(band);
            Left { over, band }
        });
        Ok(Self {
            events,
            markers,
            leases,
            freed,
            floor: level(&db.floor(FLOW)?.unwrap_or_default()),
            target: small(&progress(conn, FLOW)?.viewpoint)?,
            locks: world.locks(FLOW)?,
            kept: kept.collect(),
            tasks: world.tasks(FLOW)?,
            erased,
            retired,
        })
    }
}

fn traces(test: &str, init: Option<&str>) {
    let driver = LeasesDriver::new().unwrap();
    replay(driver, test, ("leases_server", init), (20, 60));
}
#[test]
fn leases_traces() {
    traces("leases_traces", None);
}
#[test]
fn kept_leases_traces() {
    traces("kept_leases_traces", Some("start_locked"));
}
#[test]
fn left_leases_traces() {
    traces("left_leases_traces", Some("start_left"));
}
