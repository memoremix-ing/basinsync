use anyhow::Result;
use basinsync::{
    event::{self, Marker},
    reservoir::Reservoir,
    timeline,
};
use std::{
    collections::BTreeMap,
    io::{self, Read, Write},
};

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    if args.get(1).is_some_and(|arg| {
        arg == "--revisions"
            || arg == "--inspect"
            || arg == "--locate"
            || arg == "--heap"
            || arg == "--graph"
    }) {
        let state = basinsync::turso::State::from_image(&std::fs::read(
            args.get(2)
                .ok_or_else(|| anyhow::anyhow!("missing database path"))?,
        )?)?;
        if args[1] == "--revisions" {
            let revisions: BTreeMap<_, _> = state
                .flows()?
                .into_keys()
                .map(|flow| {
                    let revision = state.flow_revision(&flow)?.unwrap().to_string();
                    Ok((flow, revision))
                })
                .collect::<Result<_>>()?;
            serde_json::to_writer(io::stdout(), &revisions)?;
            return Ok(());
        }
        if args[1] == "--graph" {
            serde_json::to_writer(io::stdout(), &state.heap_counts()?)?;
            return Ok(());
        }
        if args[1] == "--heap" {
            let id = args
                .get(3)
                .ok_or_else(|| anyhow::anyhow!("missing node id"))?;
            let node = state
                .heap_node(id)?
                .ok_or_else(|| anyhow::anyhow!("missing heap node"))?;
            let owner = args
                .get(4)
                .ok_or_else(|| anyhow::anyhow!("missing retainer"))?;
            serde_json::to_writer(
                io::stdout(),
                &serde_json::json!({"id":id,"length":node.length,"context":node.context,"reserved":node.reserved,"etag":node.etag,"promoted":node.promoted,"marked":node.marked,"revision":node.revision,"freed":node.freed,"children":state.heap_children(id)?,"retained":state.heap_edge(id,owner)?}),
            )?;
            return Ok(());
        }
        if args[1] == "--locate" {
            let flow = args
                .get(3)
                .ok_or_else(|| anyhow::anyhow!("missing Flow id"))?;
            let viewpoint = basinsync::lexidecimal::Viewpoint::parse(
                args.get(4)
                    .ok_or_else(|| anyhow::anyhow!("missing Viewpoint"))?,
            )?;
            let row = state
                .location(flow, &viewpoint)?
                .ok_or_else(|| anyhow::anyhow!("missing marker location"))?;
            serde_json::to_writer(
                io::stdout(),
                &serde_json::json!({"upstream":basinsync::lexidecimal::encode(&num_bigint::BigInt::from(row.upstream)),"downstream":viewpoint.lexidecimal(),"offset":row.offset,"length":row.length,"sha384":row.sha384}),
            )?;
            return Ok(());
        }
        let flows: BTreeMap<_, _> = state
            .flows()?
            .into_iter()
            .map(|(flow, vp)| (flow, vp.decimal()))
            .collect();
        serde_json::to_writer(
            io::stdout(),
            &serde_json::json!({"milestone":state.milestone()?,"flows":flows}),
        )?;
        return Ok(());
    }
    let mut json = String::new();
    io::stdin().read_to_string(&mut json)?;
    let markers: BTreeMap<String, Marker> = serde_json::from_str(&json)?;
    if args.get(1).is_some_and(|arg| arg == "--padded") {
        use std::sync::Arc;
        use turso_core::{
            CheckpointMode, ConnectOpts, Database, OpenOptions, SqliteDialect, io::PlatformIO,
        };
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("fixture.turso");
        std::fs::write(
            &path,
            basinsync::turso::State::genesis(Reservoir::Basin)?.image()?,
        )?;
        {
            let db = Database::open(
                Arc::new(PlatformIO::new()?),
                path.to_str().unwrap(),
                OpenOptions::new(Arc::new(SqliteDialect)),
            )?;
            let conn = db.connect(ConnectOpts::new())?;
            conn.execute(
                "CREATE TABLE padding (bytes BLOB); INSERT INTO padding VALUES (zeroblob(9437184))",
            )?;
            conn.checkpoint(CheckpointMode::Truncate {
                upper_bound_inclusive: None,
            })?;
        }
        // A documented first event: both databases' edits, with the padded
        // image as default.turso's initial image, which readers adopt.
        let mut basin = timeline::State {
            database: Some(basinsync::turso::State::from_image(&std::fs::read(path)?)?),
            ..timeline::State::default()
        };
        let prepared = basin.prepare_wal(vec![event::FlowCommand { markers }])?;
        io::stdout().write_all(prepared.bytes())?;
        return Ok(());
    }
    // Legacy single-tuple event, which only this repository's server reads.
    let command = timeline::State::default().prepare(markers)?.1;
    io::stdout().write_all(&event::encode(command)?)?;
    Ok(())
}
