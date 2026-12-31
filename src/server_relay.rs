//! The HTTP API of a server that may follow: requests go to whoever leads.
use super::{
    server_auth::{self, Caller},
    server_role::{Forwarded, Role, Term},
    server_rsocket::{self, Endpoint},
    *,
};
use axum::{
    body::{Body, to_bytes},
    extract::Request,
    http::{Method, Uri, header::CONTENT_TYPE},
    middleware::Next,
};
use basinsync::follower::{Message as Tuple, Request as Carried, Response as Returned};
use iroh::endpoint::{RecvStream, SendStream};
use tower::ServiceExt;

/// Marks a response that says that publication stopped.
#[derive(Clone)]
pub struct Stopped;

/// Whether `response` came from a term that wrote nothing for it.
fn unapplied(term: &Term, response: &Response) -> bool {
    matches!(&term.role, Role::Leading(reign) if reign.lost())
        && response.extensions().get::<Stopped>().is_some()
}

fn content_type(headers: &axum::http::HeaderMap) -> Option<String> {
    Some(headers.get(CONTENT_TYPE)?.to_str().ok()?.to_owned())
}

/// Give each request the term that decides it, or forward it to the leader. One
/// that a lost term handed back goes to the next.
pub async fn relay(State(app): State<Shared>, mut request: Request, next: Next) -> Response {
    // A follower's request belongs to one term, and a WebSocket's to those of their turns.
    if request.extensions().get::<Arc<Term>>().is_some()
        || request.uri().path() == server_rsocket::PATH
    {
        return next.run(request).await;
    }
    let caller = Caller::of(request.headers());
    let refusal = match app.door.admits(caller.0.as_ref()).await {
        Ok(true) => None,
        Ok(false) => Some(basinsync::auth::Refusal::Unauthenticated.into()),
        Err(error) => {
            tracing::warn!(error = format!("{error:#}"), "API key lookup failed");
            Some(stopped())
        }
    };
    if let Some(refusal) = refusal {
        return server_auth::fail(&app, request.uri(), refusal);
    }
    request.extensions_mut().insert(caller.clone());
    let Some(held) = &app.held else {
        let term = app.route.next(None).await;
        request.extensions_mut().insert(term);
        return next.run(request).await;
    };
    let read = request.method() == Method::GET || request.method() == Method::HEAD;
    let (parts, body) = request.into_parts();
    let mut _held = None;
    let body = if read {
        Bytes::new()
    } else {
        _held = held.clone().acquire_owned().await.ok();
        if _held.is_none() {
            return server_auth::fail(&app, &parts.uri, stopped());
        }
        let whole = Request::from_parts(parts.clone(), body);
        match Bytes::from_request(whole, &()).await {
            Ok(body) => body,
            Err(error) => {
                let multipart = (content_type(&parts.headers))
                    .is_some_and(|kind| kind.starts_with("multipart/form-data"));
                let kind = if multipart {
                    "invalid_multipart"
                } else {
                    "invalid_request"
                };
                let failure = Failure::new(error.status(), kind, error);
                return server_auth::fail(&app, &parts.uri, failure);
            }
        }
    };
    let mut after = None;
    loop {
        let term = app.route.next(after).await;
        if let Role::Following(link, _) = &term.role {
            // The nested router strips the prefix from `parts.uri`.
            let target = parts
                .extensions
                .get::<axum::extract::OriginalUri>()
                .map_or(&parts.uri, |original| &original.0);
            let forwarded = link
                .forward(Carried {
                    method: parts.method.to_string(),
                    target: target.to_string(),
                    content_type: content_type(&parts.headers),
                    body: body.to_vec(),
                    key: caller.0.clone(),
                })
                .await;
            match forwarded {
                Forwarded::Answered(returned) => return respond(returned),
                Forwarded::Unapplied => {}
                Forwarded::Unknown { over: true } if read => {}
                Forwarded::Unknown { .. } => {
                    return server_auth::fail(&app, &parts.uri, stopped());
                }
            }
        } else {
            let mut request = Request::from_parts(parts.clone(), Body::from(body.clone()));
            request.extensions_mut().insert(term.clone());
            let response = next.clone().run(request).await;
            if !unapplied(&term, &response) {
                return response;
            }
        }
        after = Some(term.number);
    }
}

fn respond(returned: Returned) -> Response {
    let mut response = Response::new(Body::from(returned.body));
    *response.status_mut() =
        StatusCode::from_u16(returned.status).unwrap_or(StatusCode::BAD_GATEWAY);
    if let Some(kind) = returned.content_type.and_then(|kind| kind.parse().ok()) {
        response.headers_mut().insert(CONTENT_TYPE, kind);
    }
    if response.status() == StatusCode::UNAUTHORIZED {
        server_auth::challenge(&mut response);
    }
    response
}

/// Decides what followers forward.
#[derive(Clone)]
pub struct Clerk {
    pub router: Router,
    /// Closed once the server takes no more writes.
    pub admission: Arc<Semaphore>,
    pub endpoint: Endpoint,
}

impl Clerk {
    /// Run a request through this server's own API. `None` promises that the request was not and will not be applied.
    async fn decide(&self, term: Arc<Term>, carried: Carried) -> Result<Option<Returned>> {
        let open = !self.admission.is_closed();
        if !matches!(&term.role, Role::Leading(reign) if open && !reign.queue.is_closed()) {
            return Ok(None);
        }
        let target: Uri = carried.target.parse()?;
        // Only the API is forwarded, not what a server says of itself.
        anyhow::ensure!(target.path().starts_with("/api/"), "not an API request");
        let mut request = Request::builder()
            .method(carried.method.as_str())
            .uri(target)
            .extension(term.clone())
            .extension(Caller(carried.key));
        if let Some(kind) = carried.content_type {
            request = request.header(CONTENT_TYPE, kind);
        }
        let request = request.body(Body::from(carried.body))?;
        let Ok(response) = self.router.clone().oneshot(request).await;
        if unapplied(&term, &response) {
            return Ok(None);
        }
        Ok(Some(Returned {
            status: response.status().as_u16(),
            content_type: content_type(response.headers()),
            body: to_bytes(response.into_body(), usize::MAX).await?.to_vec(),
        }))
    }
    /// Serve a stream that `first` opened, while `term` lasts. Its room is kept until it is
    /// decided.
    pub async fn serve(
        &self,
        term: Arc<Term>,
        (first, room): (Tuple, OwnedSemaphorePermit),
        mut send: SendStream,
        recv: RecvStream,
    ) -> Result<()> {
        let carried = match first {
            Tuple::Forward(carried) => carried,
            Tuple::Channel { key } => {
                drop(room);
                return self.endpoint.serve(term, key, send, recv).await;
            }
            _ => bail!("not a request"),
        };
        let returned = self.decide(term, carried).await?;
        drop(room);
        send.write_all(&Tuple::Forwarded(returned).encode()?)
            .await?;
        send.finish()?;
        Ok(())
    }
}

/// 200 while this server can settle requests.
pub async fn health(State(app): State<Shared>) -> StatusCode {
    match (app.report)() {
        true => StatusCode::OK,
        false => StatusCode::SERVICE_UNAVAILABLE,
    }
}
