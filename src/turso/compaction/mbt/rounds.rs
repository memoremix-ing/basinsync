//! `specs/compaction_server.qnt`. What a server sent of BulkOrders is kept, so that a PUT or a
//! DELETE of one can land again.
use super::*;
use crate::{analogue, epilogue, fake_s3::Object, object_read, promotion, sequence};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct Order {
    lo: i64,
    hi: i64,
}
/// The spec's observable variables, and its own of what is to be done.
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Compacted {
    events: i64,
    orders: BTreeSet<Order>,
    stored: BTreeSet<Order>,
    objects: BTreeSet<Order>,
    compacted: i64,
    covers: Vec<i64>,
    threshold: i64,
    target: i64,
    kept: BTreeSet<Range>,
    tasks: BTreeSet<Range>,
    looks: bool,
    rows: BTreeSet<i64>,
    markers: BTreeSet<i64>,
    tombstones: BTreeSet<i64>,
    signs: BTreeSet<i64>,
    marking: BTreeSet<i64>,
    locks: BTreeSet<i64>,
}

struct Rounds {
    world: World,
    revision: uuid::Uuid,
    /// What each marker was committed with.
    covers: Vec<i64>,
    /// Every BulkOrder that was ever sent.
    sent: BTreeMap<String, Object>,
    locks: Locks,
}
impl Rounds {
    fn new() -> Result<Self> {
        let mut world = World::new();
        world.store = Some(Store::new());
        world.open(FLOW)?;
        Ok(Self {
            revision: world.revision(FLOW)?,
            world,
            covers: vec![],
            sent: BTreeMap::new(),
            locks: Locks::default(),
        })
    }
    fn conn(&self) -> &Arc<Connection> {
        self.world.db().connection()
    }
    fn store(&self) -> &Store {
        self.world.store.as_ref().unwrap()
    }
    fn prefix(&self) -> String {
        flow_orders::prefix(FLOW, &self.revision)
    }
    /// The BulkOrders in the bucket, and their keys.
    fn objects(&self) -> BTreeMap<Order, String> {
        let (prefix, store) = (self.prefix(), self.store().fake.store());
        let keys = store.objects.keys();
        let found =
            keys.filter_map(|key| Some((analogue::Order::from_key(&prefix, key).ok()?, key)));
        let found = found.map(|(order, key)| {
            let (lo, hi) = (
                int(&order.lowest).unwrap(),
                int(&order.highest).unwrap() - 1,
            );
            (Order { lo, hi }, key.clone())
        });
        found.collect()
    }
    /// Do something that uploads BulkOrders, but have those that are new land later.
    fn send<T>(&mut self, act: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        let before = self.objects();
        let done = act(self)?;
        for (order, key) in self.objects() {
            if !before.contains_key(&order) {
                let object = self.store().fake.store().objects.remove(&key).unwrap();
                self.sent.insert(key, object);
            }
        }
        Ok(done)
    }
    fn key_of(&self, o: Order) -> Result<String> {
        let mut keys = self.sent.keys();
        let found = keys.find(|key| {
            let order = analogue::Order::from_key(&self.prefix(), key).unwrap();
            order.lowest == (o.lo as u64).into() && order.highest == (o.hi as u64 + 1).into()
        });
        found.cloned().context("a BulkOrder that was never sent")
    }

    fn deliver(&mut self, count: i64) -> Done {
        let delta = Append {
            events: vec![World::event()?],
            ..Default::default()
        };
        let deltas = vec![delta; count as usize];
        ensure!(self.world.append(FLOW, deltas)?, "no delta");
        Ok(())
    }
    fn commit(&mut self, covers: i64) -> Done {
        let viewpoint = self.world.writer.expected(FLOW)?;
        let marker = batch::tests::marker(&viewpoint, covers.try_into()?);
        ensure!(self.world.publish(FLOW, marker)?, "no marker");
        self.covers.push(covers);
        while self.world.sweep(8)? {}
        Ok(())
    }
    fn plan(&mut self) -> Done {
        self.send(|this| {
            for sealed in this.world.order(FLOW, usize::MAX)? {
                this.store().upload(FLOW, this.revision, &sealed)?;
            }
            Ok(())
        })
    }
    fn land(&mut self, o: Order) -> Done {
        let key = self.key_of(o)?;
        let object = self.sent[&key].clone();
        self.store().fake.store().objects.insert(key, object);
        Ok(())
    }
    fn complete(&mut self, o: Order) -> Done {
        let etag = self.sent[&self.key_of(o)?].etag.clone();
        self.world.complete(FLOW, &o.lo.try_into()?, etag)
    }
    fn promote(&mut self, vp: i64) -> Done {
        // Each branch that took a lock has a marker to promote too, and may be before this one.
        let work = promotion::scan(self.world.snapshot.as_ref().unwrap(), 4096, 32)?;
        let mut ready = work.ready.into_iter();
        let task = ready.find(|task| task.flow == FLOW && task.viewpoint == vp.to_string());
        let signs = vec![task.context("not to be promoted")?];
        let store = self.store();
        let signed = promotion::confirm_signs(&store.bucket, signs, 1);
        let command = promotion::Command {
            signed: store.runtime.block_on(signed),
            at: cleanup::now()?,
            ..Default::default()
        };
        let prepared = self.world.writer.prepare_promotion(command)?;
        self.world.apply(prepared.context("nothing to promote")?)
    }
    fn replicate(&mut self, vp: i64) -> Done {
        let location = self.world.db().location(FLOW, &at(vp))?;
        let location = location.context("no such marker")?;
        let (store, viewpoint) = (self.store(), at(vp));
        let place = (FLOW, &self.revision);
        let copy = crate::backup::replicate_marker(&store.bucket, place, &viewpoint, &location);
        store.runtime.block_on(copy)
    }

    /// What the server makes of the round that is asked for.
    fn prepare(&self) -> Result<compaction::Ready> {
        let store = self.store();
        let snapshot = self.world.snapshot.as_ref().unwrap();
        let asked = round(self.conn(), FLOW)?.context("no round is asked for")?;
        let revision = (&self.revision, &asked);
        let ready = compaction::prepare(&store.bucket, snapshot, FLOW, revision, LATER.into());
        store.runtime.block_on(ready)
    }
    fn ready(&self) -> Result<Step> {
        match self.prepare()? {
            compaction::Ready::Begin(step) => Ok(step),
            _ => anyhow::bail!("no round can begin"),
        }
    }
    fn refuse_begin(&mut self) -> Done {
        let asked = round(self.conn(), FLOW)?.context("no round is asked for")?;
        let unsettled = unsettled(self.conn(), FLOW, &asked)?;
        match self.prepare()? {
            compaction::Ready::Begin(_) => refused(true),
            compaction::Ready::Waiting => {
                // Nor does one that was made ready before.
                let early = Step::Begin {
                    viewpoint: asked,
                    floor: vec![],
                    kept: vec![],
                    recheck: LATER.into(),
                };
                refused(self.world.take(FLOW, 1, early)?)
            }
            compaction::Ready::Unarchived => refused(unsettled),
        }
    }
    fn trim(&mut self, r: &Range) -> Result<Option<Step>> {
        let erasure = self.world.task(FLOW, r)?;
        self.send(|this| {
            let snapshot = this.world.snapshot.as_ref().unwrap();
            let (place, store) = ((FLOW, &this.revision), this.store());
            let trim = compaction::trim(&store.bucket, snapshot, place, &erasure);
            store.runtime.block_on(trim)
        })
    }
    fn delete(&mut self, r: Option<&Range>) -> Done {
        let span = r.map(|r| self.world.task(FLOW, r)).transpose()?;
        let (store, place) = (self.store(), (FLOW, &self.revision));
        let latest = || Ok(self.world.snapshot.clone().unwrap());
        store.runtime.block_on(async {
            match span {
                Some(task) => {
                    compaction::delete_orders(&store.bucket, latest, place, &task.span).await
                }
                None => compaction::delete_late(&store.bucket, latest, place).await,
            }
        })?;
        Ok(())
    }
    fn look(&mut self) -> Done {
        self.delete(None)?;
        let prioritized = recheck(self.conn(), FLOW)?.context("nothing to look for")?;
        self.world.must(FLOW, Step::Forget { prioritized })
    }
    fn first(&self, r: &Range, wanted: impl Fn(i64) -> bool) -> Result<Viewpoint> {
        let task = self.world.task(FLOW, r)?;
        for viewpoint in erasure::markers(
            &Rows::of(self.conn().clone()),
            FLOW,
            &task,
            usize::from(u8::MAX),
        )? {
            if wanted(small(&viewpoint)?) {
                return Ok(viewpoint);
            }
        }
        anyhow::bail!("no such marker is left")
    }
    fn retire(&mut self, r: &Range) -> Done {
        let gone = self.epilogue()?;
        let gone = &gone[1];
        let viewpoint = self.first(r, |vp| !gone.contains(&vp))?;
        let store = self.store();
        let retired = compaction::retire(&store.bucket, FLOW, &self.revision, &viewpoint);
        store.runtime.block_on(retired)
    }
    fn drop(&mut self, r: &Range) -> Done {
        let (erasure, through) = (at(r.first), self.first(r, |_| true)?);
        self.world.must(FLOW, Step::Markers { erasure, through })
    }
    fn finish(&mut self, r: &Range) -> Result<bool> {
        let (erasure, recheck) = (at(r.first), LATER.into());
        self.world.take(FLOW, 1, Step::Done { erasure, recheck })
    }
    /// The markers in the Epilogue, the tombstones there, and the signs.
    fn epilogue(&self) -> Result<[BTreeSet<i64>; 3]> {
        let store = self.store().fake.store();
        let mut found: [BTreeSet<i64>; 3] = Default::default();
        for vp in 1..=self.covers.len() as i64 {
            let key = epilogue::flow_key(FLOW, &self.revision, &at(vp))?;
            if let Some(object) = store.objects.get(&key) {
                found[usize::from(object.bytes == sequence::TOMBSTONE)].insert(vp);
            }
            let sign = epilogue::flow_promotion_key(FLOW, &self.revision, &at(vp))?;
            if store.objects.contains_key(&sign) {
                found[2].insert(vp);
            }
        }
        Ok(found)
    }

    /// Three promoted markers, and a lock between the first two. The first BulkOrder ends after
    /// `end`, of so many events. All of the markers but one may be in the Epilogue.
    fn start(&mut self, end: i64, events: i64, missing: Option<i64>) -> Done {
        *self = Self::new()?;
        self.deliver(end)?;
        self.plan()?;
        let order = Order { lo: 1, hi: end };
        self.land(order)?;
        self.complete(order)?;
        if events > end {
            self.deliver(events - end)?;
        }
        for (vp, covers) in [(1, 1), (2, 3), (3, 4)] {
            self.commit(covers)?;
            self.promote(vp)?;
            if missing != Some(vp) {
                self.replicate(vp)?;
            }
        }
        ensure!(self.locks.lock(&mut self.world, 2)?);
        self.world.ask(FLOW, 3)
    }
    /// Let go of the events of the last of these markers' tasks.
    fn erase_last(&mut self) -> Done {
        let last = Range {
            first: 2,
            until: 3,
            after: 3,
            through: 4,
        };
        self.trim(&last)?;
        self.land(Order { lo: 1, hi: 3 })?;
        let step = self.trim(&last)?.context("nothing to let go of")?;
        self.world.must(FLOW, step)?;
        self.delete(Some(&last))
    }
}

impl Driver for Rounds {
    type State = Compacted;

    fn step(&mut self, step: &Taken) -> Done {
        switch!(step {
            begun => *self = Self::new()?,
            start_sharedServer(later: bool) => {
                match later {
                    true => self.start(4, 4, Some(2))?,
                    false => self.start(5, 5, None)?,
                }
                let step = self.ready()?;
                self.world.must(FLOW, step)?;
                if later {
                    self.erase_last()?;
                }
            },
            start_unarchivedServer => self.start(1, 5, None)?,
            deliver(count: i64) => self.deliver(count)?,
            commit(milestone: i64) => self.commit(milestone)?,
            serverRequest(vp: i64) => self.world.ask(FLOW, vp)?,
            serverTakeBack(vp: i64) => self.world.ask(FLOW, vp)?,
            refuseRequest => {
                let (viewpoint, recheck) = (progress(self.conn(), FLOW)?.requested, LATER.into());
                refused(self.world.take(FLOW, 1, Step::Ask { viewpoint, recheck })?)?;
            },
            lock(m: i64) => ensure!(self.locks.lock(&mut self.world, m)?, "no branch"),
            unlock(m: i64) => self.locks.unlock(&mut self.world, m)?,
            promote(vp: i64) => self.promote(vp)?,
            replicate(vp: i64) => self.replicate(vp)?,
            serverPlan => self.plan()?,
            land(o: Order) => self.land(o)?,
            complete(o: Order) => self.complete(o)?,
            serverReady => drop(self.ready()?),
            serverBegin => {
                let step = self.ready()?;
                self.world.must(FLOW, step)?;
            },
            refuseBegin => self.refuse_begin()?,
            serverTrim(r: Range) => drop(self.trim(&r)?),
            serverCut(r: Range) => {
                let step = self.trim(&r)?.context("nothing to let go of")?;
                self.world.must(FLOW, step)?;
            },
            refuseCut(r: Range) => {
                let (erasure, trimmed) = (at(r.first), vec![]);
                refused(self.world.take(FLOW, 1, Step::Cut { erasure, trimmed })?)?;
            },
            serverList(r: Range) => self.delete(Some(&r))?,
            serverTidy => self.delete(None)?,
            serverLook => self.look()?,
            erase(o: Order) => {
                // What was deleted once was sent once.
                let (key, store) = (self.key_of(o)?, self.store());
                store.runtime.block_on(object_read::delete(&store.bucket, &key))?;
            },
            serverRetire(r: Range) => self.retire(&r)?,
            serverDrop(r: Range) => self.drop(&r)?,
            serverFinish(r: Range) => ensure!(self.finish(&r)?, "a task has more to do"),
            refuseFinish(r: Range) => refused(self.finish(&r)?)?,
            crash => self.world.restart()?,
        })
    }
}

impl SpecState<Rounds> for Compacted {
    fn from_driver(driver: &Rounds) -> Result<Self> {
        let (world, conn) = (&driver.world, driver.conn());
        let mut rows = BTreeSet::new();
        for (vp, covers) in (1..).zip(&driver.covers) {
            if let Some(place) = world.db().location(FLOW, &at(vp))? {
                ensure!(
                    int(&place.covers)? == *covers,
                    "marker {vp} covers {}",
                    place.covers
                );
                rows.insert(vp);
            }
        }
        let (mut orders, mut stored) = (BTreeSet::new(), BTreeSet::new());
        for planned in flow_orders::all(&Rows::of(conn.clone()))? {
            let order = planned.manifest.order();
            let (lo, hi) = (int(&order.lowest)?, int(&order.highest)? - 1);
            orders.insert(Order { lo, hi });
            if !planned.etag.is_empty() {
                stored.insert(Order { lo, hi });
            }
        }
        let tail =
            crate::deltaflow::Row::load(&Rows::of(conn.clone()), FLOW)?.context("no Flow")?;
        let marking = "SELECT viewpoint FROM marking_tasks WHERE flow=?1";
        let marking = strings(conn, marking, &[FLOW])?.into_iter();
        let [markers, tombstones, signs] = driver.epilogue()?;
        let progress = progress(conn, FLOW)?;
        Ok(Self {
            events: int(&tail.at.milestone)?,
            orders,
            stored,
            objects: driver.objects().into_keys().collect(),
            compacted: int(&flow_orders::compacted(&Rows::of(conn.clone()), FLOW)?.milestone)?,
            covers: driver.covers.clone(),
            threshold: small(&progress.requested)?,
            target: small(&progress.viewpoint)?,
            kept: world
                .kept(FLOW)?
                .into_iter()
                .map(|(range, _)| range)
                .collect(),
            tasks: world.tasks(FLOW)?,
            looks: recheck(conn, FLOW)?.is_some(),
            rows,
            markers,
            tombstones,
            signs,
            marking: marking.map(|vp| Ok(vp.parse()?)).collect::<Result<_>>()?,
            locks: world.locks(FLOW)?,
        })
    }
}

fn traces(test: &str, init: &str) {
    let driver = Rounds::new().unwrap();
    replay(driver, test, ("compaction_server", Some(init)), (20, 60));
}
#[test]
fn rounds_traces() {
    traces("rounds_traces", "begun");
}
#[test]
fn shared_order_traces() {
    traces("shared_order_traces", "start_sharedServer");
}
#[test]
fn unarchived_traces() {
    traces("unarchived_traces", "start_unarchivedServer");
}
