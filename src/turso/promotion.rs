use super::cleanup::execute;
use super::*;
use crate::heap;

/// Have a marker retain what it refers to, and queue its promotion.
pub(super) fn retain_marker(
    conn: &Arc<Connection>,
    flow: &str,
    marker: &Marker,
    upstream: &str,
) -> Result<()> {
    let viewpoint = marker.validate()?;
    let owner = heap::marker_retainer(flow, &viewpoint);
    for id in &marker.edges {
        let proof = marker
            .verified
            .get(id)
            .ok_or_else(|| anyhow::anyhow!("unverified marker edge"))?;
        let mut q = conn.prepare(
            "SELECT revision,content_length,etag,freed FROM userspace_nodes WHERE id=?1",
        )?;
        q.bind_at(NonZeroUsize::new(1).unwrap(), Value::build_text(id.clone()))?;
        let mut valid = false;
        q.run_with_row_callback(|r| {
            valid = r.get::<String>(0)? == proof.revision
                && r.get::<i64>(1)? as u64 == proof.length
                && {
                    let e = r.get::<String>(2)?;
                    e.is_empty() || e == proof.etag
                }
                && r.get::<String>(3)?.is_empty()
                && !proof.etag.is_empty();
            Ok(())
        })?;
        ensure!(valid, "marker child changed before transaction");
        execute(
            conn,
            "UPDATE userspace_nodes SET etag=?2 WHERE id=?1 AND revision=?3",
            &[id, &proof.etag, &proof.revision],
        )?;
        execute(
            conn,
            "INSERT INTO userspace_edges(node,retainer) VALUES(?1,?2) ON CONFLICT(node,retainer) DO NOTHING",
            &[id, &owner],
        )?;
    }
    execute(
        conn,
        "INSERT INTO marking_tasks(flow,viewpoint,upstream) VALUES(?1,?2,?3) ON CONFLICT(flow,viewpoint) DO NOTHING",
        &[flow, &viewpoint.decimal(), upstream],
    )
}
