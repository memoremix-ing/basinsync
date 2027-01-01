//! Model-based tests: replay traces of specs of one Flow's compaction against what the server
//! publishes to append events, commit markers, branch, and compact, and compare state after
//! every step.
//!
//! Each step is made as the server makes it and replayed into a second state, whose state is
//! compared with the spec's. What the specs' refusals ask for has to change nothing. S3 is an
//! in-process one.
use super::{
    super::deep::{Store, World},
    *,
};
use crate::{
    batch, branching, cleanup, compaction, deltaflow::Append, event, mbt::replay, store::Scan,
};
use quint_connect::{Driver, State as SpecState, Step as Taken, switch};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};

mod branches;
mod leases;
mod rounds;

type Done = quint_connect::Result;
const FLOW: &str = "f";
/// When to look for late uploads.
const LATER: &str = "9999-01-01T00:00:00Z";

fn at(viewpoint: i64) -> Viewpoint {
    Viewpoint::parse(&viewpoint.to_string()).unwrap()
}
fn small(viewpoint: &Viewpoint) -> Result<i64> {
    Ok(viewpoint.decimal().parse()?)
}
fn int(number: &BigUint) -> Result<i64> {
    Ok(number.try_into()?)
}

/// Viewpoints from `first` until `until`, and the events after `after` through `through`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct Range {
    first: i64,
    until: i64,
    after: i64,
    through: i64,
}
impl Range {
    fn kept(viewpoint: &Viewpoint, span: &Span) -> Result<Self> {
        Self::of(viewpoint, &viewpoint.next(), span)
    }
    fn of(first: &Viewpoint, until: &Viewpoint, span: &Span) -> Result<Self> {
        Ok(Self {
            first: small(first)?,
            until: small(until)?,
            after: int(&span.after)?,
            through: int(&span.through)?,
        })
    }
}

/// What the drivers ask of a server. Each says whether it did that.
impl World {
    fn publish(&mut self, flow: &str, marker: event::Marker) -> Result<bool> {
        let markers = [(flow.into(), marker)].into();
        let commands = vec![event::FlowCommand { markers }];
        match self.writer.prepare(commands) {
            Ok(prepared) => self.apply(prepared).map(|()| true),
            Err(_) => Ok(false),
        }
    }
    fn branch(&mut self, destination: &str, source: &str, milestone: i64) -> Result<bool> {
        let command = branching::Command {
            destination: destination.into(),
            source: source.into(),
            milestone: Some(milestone.try_into()?),
            at: cleanup::now()?,
        };
        match self.writer.prepare_branch(&command)? {
            Ok((prepared, _)) => self.apply(prepared).map(|()| true),
            Err(_) => Ok(false),
        }
    }
    fn take(&mut self, flow: &str, edge_limit: usize, step: Step) -> Result<bool> {
        let command = Command {
            flow: flow.into(),
            step,
            at: cleanup::now()?,
            edge_limit,
        };
        let prepared = self.writer.prepare_compaction(&command)?;
        let applied = prepared.is_some();
        if let Some(prepared) = prepared {
            self.apply(prepared)?;
        }
        Ok(applied)
    }
    fn must(&mut self, flow: &str, step: Step) -> Done {
        let what = format!("{step:?}");
        ensure!(self.take(flow, 1, step)?, "the server refuses {what}");
        Ok(())
    }
    fn ask(&mut self, flow: &str, viewpoint: i64) -> Done {
        let (viewpoint, recheck) = (at(viewpoint), LATER.into());
        self.must(flow, Step::Ask { viewpoint, recheck })
    }

    fn task(&self, flow: &str, r: &Range) -> Result<Erasure> {
        let rows = Rows::of(self.db().connection().clone());
        erasure::beginning(&rows, flow, &at(r.first))?.context("no such task")
    }
    fn tasks(&self, flow: &str) -> Result<BTreeSet<Range>> {
        let tasks = erasure::erasures(&Rows::of(self.db().connection().clone()), flow)?.into_iter();
        let tasks = tasks.map(|task| Range::of(&task.viewpoint, &task.until, &task.span));
        tasks.collect()
    }
    /// The ranges kept, each with the leases that it relies on.
    fn kept(&self, flow: &str) -> Result<Vec<(Range, Option<Leases>)>> {
        let kept = Scan::of("kept_ranges", "flow viewpoint")?.with(texts([flow]));
        let kept = self.db().rows().first(&kept, usize::MAX)?;
        let kept = kept.iter().map(|kept| {
            let marker = Viewpoint::from_natural(kept.text("viewpoint")?)?;
            let range = Range::kept(&marker, &erasure::span(kept)?)?;
            Ok((range, Leases::of(kept)?))
        });
        kept.collect()
    }
    /// The Milestones that are locked.
    fn locks(&self, flow: &str) -> Result<BTreeSet<i64>> {
        let found = self.replay.flow_locks(flow, None, 100)?.found;
        found.iter().map(|lock| int(&lock.milestone)).collect()
    }
}

/// Branches that lock a Flow, by Milestone.
#[derive(Default)]
struct Locks {
    branches: BTreeMap<i64, String>,
    made: usize,
}
impl Locks {
    fn lock(&mut self, world: &mut World, m: i64) -> Result<bool> {
        self.made += 1;
        let branch = format!("b{}", self.made);
        let locked = world.branch(&branch, FLOW, m)?;
        if locked {
            self.branches.insert(m, branch);
        }
        Ok(locked)
    }
    /// Have the branch commit its first marker.
    fn unlock(&mut self, world: &mut World, m: i64) -> Done {
        let branch = self.branches.remove(&m).context("no such lock")?;
        let first = batch::tests::marker(&Viewpoint::first(), 0);
        ensure!(world.publish(&branch, first)?, "a branch without a marker");
        Ok(())
    }
}

fn refused(accepted: bool) -> Done {
    ensure!(!accepted, "the server does what it has to refuse");
    Ok(())
}
