//! `specs/branching_server.qnt`. Every event has a BulkOrder of its own.
use super::*;

const FLOWS: [&str; 3] = ["a", "b", "c"];

#[derive(Debug, Default, PartialEq, Eq, Deserialize)]
struct Origin {
    source: String,
    milestone: i64,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Marker {
    covers: i64,
}
/// The spec's observable variables, and where each branch was to be read from at first.
#[derive(Debug, Default, PartialEq, Eq, Deserialize)]
struct Branched {
    flows: BTreeSet<String>,
    events: BTreeMap<String, i64>,
    markers: BTreeMap<String, Vec<Marker>>,
    origins: BTreeMap<String, Origin>,
    bases: BTreeMap<String, i64>,
    locks: BTreeSet<String>,
    threshold: BTreeMap<String, i64>,
    target: BTreeMap<String, i64>,
    kept: BTreeMap<String, BTreeSet<Range>>,
    erasing: BTreeMap<String, BTreeSet<Range>>,
    erased: BTreeMap<String, BTreeSet<i64>>,
    retired: BTreeMap<String, BTreeSet<i64>>,
}

struct Branches {
    world: World,
    /// What each marker of a Flow was committed with.
    covers: BTreeMap<String, Vec<i64>>,
    bases: BTreeMap<String, i64>,
    /// The step that is to begin a Flow's round.
    plans: BTreeMap<String, Step>,
}
impl Branches {
    fn new() -> Result<Self> {
        let mut world = World::new();
        world.open("a")?;
        Ok(Self {
            world,
            covers: FLOWS.map(|flow| (flow.into(), vec![])).into(),
            bases: FLOWS.map(|flow| (flow.into(), 0)).into(),
            plans: BTreeMap::new(),
        })
    }
    fn deliver(&mut self, flow: &str) -> Done {
        self.world.feed(flow, vec![(None, vec![])])
    }
    fn commit(&mut self, flow: &str, covers: i64) -> Result<bool> {
        let viewpoint = self.world.writer.expected(flow)?;
        let marker = batch::tests::marker(&viewpoint, covers.try_into()?);
        let accepted = self.world.publish(flow, marker)?;
        if accepted {
            self.covers.get_mut(flow).unwrap().push(covers);
        }
        Ok(accepted)
    }
    fn branch(&mut self, d: &str, s: &str, m: i64) -> Result<bool> {
        if !self.world.branch(d, s, m)? {
            return Ok(false);
        }
        let origin = self.world.replay.origin(d)?.context("no branch")?;
        let base = origin.base.context("a branch without a lock")?;
        self.bases.insert(d.into(), small(&base)?);
        Ok(true)
    }
    fn look(&mut self, flow: &str) -> Done {
        let conn = self.world.db().connection();
        let asked = round(conn, flow)?.context("no round is asked for")?;
        let step = compaction::begin(conn, flow, &asked, LATER.into())?;
        self.plans.insert(flow.into(), step);
        Ok(())
    }
    /// Publish it if it still applies, as the spec's state tells.
    fn begin(&mut self, flow: &str) -> Done {
        self.world.settle()?;
        let step = self.plans.remove(flow).context("nothing to begin")?;
        self.world.take(flow, 1, step)?;
        Ok(())
    }
    fn erase(&mut self, flow: &str, r: &Range) -> Done {
        let task = self.world.task(flow, r)?;
        let erasure = task.viewpoint;
        let cut = Step::Cut {
            erasure: erasure.clone(),
            trimmed: vec![],
        };
        if r.after < r.through {
            self.world.must(flow, cut)?;
        }
        while let Some(through) = self.world.left(flow, r)? {
            let erasure = erasure.clone();
            self.world.must(flow, Step::Markers { erasure, through })?;
        }
        let recheck = LATER.into();
        self.world.must(flow, Step::Done { erasure, recheck })
    }

    /// Three events of "a", each with a marker, and branches after some of them.
    fn start(&mut self, branches: &[(&str, i64)]) -> Done {
        *self = Self::new()?;
        for n in 1..=3 {
            self.deliver("a")?;
            ensure!(self.commit("a", n)?);
        }
        for (branch, m) in branches {
            ensure!(self.branch(branch, "a", *m)?);
        }
        self.world.ask("a", 3)
    }
}
impl World {
    /// The first marker that a task still has.
    fn left(&self, flow: &str, r: &Range) -> Result<Option<Viewpoint>> {
        let task = self.task(flow, r)?;
        Ok(first(erasure::markers(
            &Rows::of(self.db().connection().clone()),
            flow,
            &task,
            1,
        )?))
    }
}

#[derive(Debug, Deserialize)]
struct Branch {
    d: String,
    s: String,
    m: i64,
}
impl Driver for Branches {
    type State = Branched;

    fn step(&mut self, step: &Taken) -> Done {
        switch!(step {
            init => *self = Self::new()?,
            start_kept => {
                self.start(&[("b", 1)])?;
                self.look("a")?;
                self.begin("a")?;
            },
            start_two => self.start(&[("b", 1), ("c", 2)])?,
            deliver(f: String) => self.deliver(&f)?,
            commit(f: String, m: i64) => ensure!(self.commit(&f, m)?, "no marker"),
            refuseCommit(f: String, m: i64) => refused(self.commit(&f, m)?)?,
            serverBranch(d: String, s: String, m: i64) => {
                ensure!(self.branch(&d, &s, m)?, "no branch");
            },
            refuseBranches(branches: Vec<Branch>) => {
                for Branch { d, s, m } in branches {
                    refused(self.branch(&d, &s, m)?).with_context(|| format!("{d} from {m} of {s}"))?;
                }
            },
            request(f: String, vp: i64) => self.world.ask(&f, vp)?,
            look(f: String) => self.look(&f)?,
            begin(f: String) => self.begin(&f)?,
            erase(f: String, r: Range) => self.erase(&f, &r)?,
        })
    }
}

impl SpecState<Branches> for Branched {
    fn from_driver(driver: &Branches) -> Result<Self> {
        let (world, state) = (&driver.world, &driver.world.replay);
        let conn = world.db().connection();
        let mut found = Self {
            bases: driver.bases.clone(),
            ..Default::default()
        };
        for flow in FLOWS {
            let name = || flow.to_owned();
            let tail = crate::deltaflow::Row::load(&Rows::of(conn.clone()), flow)?;
            let count = tail
                .as_ref()
                .map_or(Ok(0), |tail| int(&tail.at.milestone))?;
            if tail.is_some() {
                found.flows.insert(name());
            }
            let origin = match state.origin(flow)? {
                Some(origin) => {
                    if let Some(base) = origin.base {
                        found.locks.insert(name());
                        // What it is read from is there.
                        ensure!(
                            base.is_none() || state.location(&origin.source, &base)?.is_some(),
                            "{flow} has no {base:?} to be read from"
                        );
                    }
                    let milestone = int(&origin.milestone)?;
                    let source = origin.source;
                    Origin { source, milestone }
                }
                None => Origin::default(),
            };
            found.origins.insert(name(), origin);
            let mut erased = BTreeSet::new();
            for n in 1..=count {
                let (after, through) = ((n - 1).try_into()?, n.try_into()?);
                if !flow_orders::has_any(&Rows::of(conn.clone()), flow, (&after, &through))? {
                    erased.insert(n);
                }
            }
            let mut retired = BTreeSet::new();
            let mut markers = vec![];
            for (vp, covers) in (1..).zip(&driver.covers[flow]) {
                match state.location(flow, &at(vp))? {
                    Some(place) => markers.push(Marker {
                        covers: int(&place.covers)?,
                    }),
                    None => {
                        retired.insert(vp);
                        markers.push(Marker { covers: *covers });
                    }
                }
            }
            let progress = progress(conn, flow)?;
            let kept = world.kept(flow)?.into_iter().map(|(range, _)| range);
            found.events.insert(name(), count);
            found.markers.insert(name(), markers);
            found.threshold.insert(name(), small(&progress.requested)?);
            found.target.insert(name(), small(&progress.viewpoint)?);
            found.kept.insert(name(), kept.collect());
            found.erasing.insert(name(), world.tasks(flow)?);
            found.erased.insert(name(), erased);
            found.retired.insert(name(), retired);
        }
        Ok(found)
    }
}

fn traces(test: &str, init: Option<&str>) {
    let driver = Branches::new().unwrap();
    replay(driver, test, ("branching_server", init), (20, 60));
}
#[test]
fn branches_traces() {
    traces("branches_traces", None);
}
#[test]
fn kept_branch_traces() {
    traces("kept_branch_traces", Some("start_kept"));
}
#[test]
fn two_branches_traces() {
    traces("two_branches_traces", Some("start_two"));
}
