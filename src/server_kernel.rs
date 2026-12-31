//! The API for compacting the Basin itself.
use crate::{server_auth::Caller, server_compaction::Decided, *};
use basinsync::{
    auth::DATASHED,
    kernel::{
        Operation,
        compaction::{Progress, Step},
    },
};
use num_bigint::BigUint;

#[cfg(test)]
mod tests;

/// A request to compact the Basin, or to say how far that has come.
pub struct Queued {
    key: Option<Presented>,
    ask: Option<Through>,
    reply: oneshot::Sender<ApiReply<Compacting>>,
    trace: obs::Submission,
}
/// Through which Milestone, or all that is published.
type Through = Option<BigUint>;

#[derive(Serialize)]
pub struct Compacting {
    compaction: Shown,
}
#[derive(Serialize)]
struct Shown {
    #[serde(serialize_with = "basinsync::json0::serialize_biguint")]
    requested: BigUint,
    #[serde(serialize_with = "basinsync::json0::serialize_biguint")]
    through: BigUint,
    #[serde(serialize_with = "basinsync::json0::serialize_biguint")]
    finished: BigUint,
}
impl From<Progress> for Compacting {
    fn from(progress: Progress) -> Self {
        Self {
            compaction: Shown {
                requested: progress.requested,
                through: progress.through,
                finished: progress.finished,
            },
        }
    }
}
fn too_high(latest: &BigUint) -> Failure {
    Failure::Beyond(MilestoneTooHigh {
        error: ApiError {
            error: "milestone_too_high",
            message: "the Basin has no such event yet".into(),
        },
        latest: latest.clone(),
    })
}

impl Queued {
    pub fn writes(&self) -> bool {
        self.ask.is_some()
    }
    pub fn span(&self) -> tracing::Span {
        self.trace.span.clone()
    }
    pub fn key(&self) -> Option<Presented> {
        self.key.clone()
    }
    pub fn reject(self, prefix: &timeline::Prefix) {
        let open = !self.reply.is_closed();
        self.trace.finish("failed", prefix.milestone(), open);
        let _ = self.reply.send(observed(Err(stopped()), prefix));
    }
    pub fn answer(self, result: Result<Progress, Failure>, prefix: &timeline::Prefix) {
        let outcome = if result.is_ok() { "ok" } else { "rejected" };
        let open = !self.reply.is_closed();
        self.trace.finish(outcome, prefix.milestone(), open);
        let _ = (self.reply).send(observed(result.map(Into::into), prefix));
    }
    /// Decide a request to compact the Basin, in its turn.
    pub fn decide(self, stager: &mut timeline::Stager, gate: &Gate) -> Decided<Compacting> {
        let mut prepared = None;
        let failed = |error: anyhow::Error| unprepared(&error);
        let decide = || {
            gate.decide(stager.auth(), self.key.as_ref(), [("admin", DATASHED)])?;
            let latest = stager.prefix().milestone().clone();
            let milestone = self.ask.flatten().unwrap_or_else(|| latest.clone());
            if milestone > latest {
                return Err(too_high(&latest));
            }
            let now = stager.compacted().map_err(failed)?;
            if milestone > now.requested {
                let ask = Operation::Compact(Step::Ask { milestone });
                prepared = Some(stager.prepare_kernel(ask).map_err(failed)?.0);
            }
            Ok(stager.compacted().map_err(failed)?.into())
        };
        let result = decide();
        Decided {
            prepared,
            result,
            reply: self.reply,
            trace: self.trace,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Asked {
    #[serde(deserialize_with = "basinsync::json0::deserialize_optional_milestone")]
    milestone: Through,
}

async fn ask(
    term: &server_role::Term,
    Caller(key): Caller,
    ask: Option<Through>,
) -> Result<ApiReply<Compacting>, Failure> {
    let (reply, answer) = oneshot::channel();
    let queued = Queued {
        key,
        ask,
        reply,
        trace: obs::Submission::new("kernel_compaction"),
    };
    let sent = term.queue()?.send(Message::Kernels(queued)).await;
    sent.map_err(|_| stopped())?;
    answer.await.map_err(|_| stopped())
}

pub async fn request(
    State(app): State<Shared>,
    Extension(term): Current,
    Extension(caller): Extension<Caller>,
    body: axum::extract::Request,
) -> Response {
    let result = async {
        let body = Bytes::from_request(body, &app)
            .await
            .map_err(|e| Failure::new(e.status(), "invalid_request", "invalid request body"))?;
        let asked: Asked = serde_json::from_slice(&body)
            .map_err(|_| Failure::bad("invalid kernel compaction request"))?;
        ask(&term, caller, Some(asked.milestone)).await
    };
    app.respond(StatusCode::ACCEPTED, result.await)
}

pub async fn status(
    State(app): State<Shared>,
    Extension(term): Current,
    Extension(caller): Extension<Caller>,
) -> Response {
    app.respond(StatusCode::OK, ask(&term, caller, None).await)
}
