use super::*;
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, Query, Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{
        Html, IntoResponse, Response, Sse,
        sse::{Event, KeepAlive},
    },
    routing::{get, post, put},
};
use std::{convert::Infallible, sync::Arc};
use subtle::ConstantTimeEq;
use tokio::sync::{Semaphore, watch};
use tokio_stream::StreamExt;

#[derive(Clone)]
struct App {
    client: Client,
    latest: watch::Receiver<Arc<Value>>,
    requests: Arc<Semaphore>,
    streams: Arc<Semaphore>,
}
type HttpResult = std::result::Result<Json<Value>, (StatusCode, String)>;
fn error(e: impl std::fmt::Display) -> (StatusCode, String) {
    (StatusCode::BAD_GATEWAY, e.to_string())
}

pub(super) async fn serve(
    client: Client,
    mut options: BTreeMap<String, String>,
    limit: u32,
    interval: u64,
) -> Result<()> {
    let address = options
        .remove("--listen")
        .unwrap_or_else(|| "127.0.0.1:8080".into())
        .parse::<std::net::SocketAddr>()?;
    ensure!(
        address.ip().is_loopback(),
        "dashboard HTTP requires a loopback listen address; use an SSH tunnel for remote access"
    );
    let run = options.remove("--workflow-run");
    let definition = options.remove("--workflow-definition");
    ensure!(
        run.is_some() == definition.is_some(),
        "provide both --workflow-run and --workflow-definition"
    );
    let benchmark = options.remove("--benchmark-results");
    ensure!(options.is_empty(), "unknown web options: {options:?}");
    let mut initial = client
        .fetch(MonitorRequest {
            topic: "status".into(),
            limit,
            ..Default::default()
        })
        .await?;
    initial["available"] = json!(true);
    attach(
        &mut initial,
        run.clone(),
        definition.clone(),
        benchmark.clone(),
    )
    .await;
    let (sender, latest) = watch::channel(Arc::new(initial));
    let poller = client.clone();
    let sampler = tokio::spawn(async move {
        let mut timer = tokio::time::interval(Duration::from_millis(interval));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        timer.tick().await;
        loop {
            timer.tick().await;
            let value = match poller
                .fetch(MonitorRequest {
                    topic: "status".into(),
                    limit,
                    ..Default::default()
                })
                .await
            {
                Ok(mut value) => {
                    value["available"] = json!(true);
                    attach(
                        &mut value,
                        run.clone(),
                        definition.clone(),
                        benchmark.clone(),
                    )
                    .await;
                    value
                }
                Err(e) => {
                    json!({"schema_version":1,"available":false,"error":e.to_string(),"sampled_at_ms":now_ms()})
                }
            };
            if sender.send(Arc::new(value)).is_err() {
                break;
            }
        }
    });
    let app = App {
        client,
        latest,
        requests: Arc::new(Semaphore::new(8)),
        streams: Arc::new(Semaphore::new(32)),
    };
    let api = Router::new()
        .route("/snapshot", get(snapshot))
        .route("/events", get(events))
        .route("/trace/{id}", get(trace))
        .route("/logs/{id}", get(logs))
        .route("/query", get(query))
        .route("/worker/{id}/{mode}", post(mode))
        .route("/config", put(config))
        .route("/metrics", get(export_metrics))
        .layer(DefaultBodyLimit::max(4096))
        .route_layer(middleware::from_fn_with_state(app.clone(), authorize));
    let router = Router::new()
        .route("/", get(|| async { Html(include_str!("dashboard.html")) }))
        .route(
            "/dashboard.js",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
                    include_str!("dashboard.js"),
                )
            }),
        )
        .route(
            "/dashboard.css",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
                    include_str!("dashboard.css"),
                )
            }),
        )
        .nest("/api", api)
        .layer(middleware::from_fn(headers))
        .with_state(app);
    let listener = tokio::net::TcpListener::bind(address).await?;
    println!("http://{}", listener.local_addr()?);
    use std::io::Write;
    std::io::stdout().flush()?;
    let result = axum::serve(listener, router)
        .with_graceful_shutdown(crate::shutdown())
        .await;
    sampler.abort();
    result?;
    Ok(())
}
async fn attach(
    value: &mut Value,
    run: Option<String>,
    definition: Option<String>,
    benchmark: Option<String>,
) {
    let local=tokio::task::spawn_blocking(move||{
        let workflow=run.zip(definition).map(|(r,d)|super::workflow(&r,&d).unwrap_or_else(|e|json!({"available":false,"reason":e.to_string()})));
        let benchmark=benchmark.map(|path|->Result<Value>{
            use std::io::Read;
            let mut bytes=Vec::new();std::fs::File::open(path)?.take(2*1024*1024+1).read_to_end(&mut bytes)?;
            ensure!(bytes.len()<=2*1024*1024,"benchmark input exceeds 2 MiB");
            let records:Value=serde_json::from_slice(&bytes)?;
            ensure!(records.is_object() || records.is_array(),"benchmark file must contain result records");
            Ok(json!({"available":true,"source":"operator-supplied benchmark file; provenance is shown verbatim","records":records}))
        }).map(|r|r.unwrap_or_else(|e|json!({"available":false,"reason":e.to_string()})));
        (workflow,benchmark)
    }).await;
    if let Ok((workflow, benchmark)) = local {
        if let Some(w) = workflow {
            value["workflows"] = w;
        }
        if let Some(b) = benchmark {
            value["benchmark_history"] = b;
        }
    }
}
async fn authorize(State(app): State<App>, request: Request, next: Next) -> Response {
    let expected = format!("Bearer {}", app.client.token.encoded());
    let valid = request
        .headers()
        .get(header::AUTHORIZATION)
        .is_some_and(|h| h.as_bytes().ct_eq(expected.as_bytes()).into());
    if !valid {
        return (StatusCode::UNAUTHORIZED, "operator bearer token required").into_response();
    }
    let Ok(_permit) = app.requests.try_acquire() else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    next.run(request).await
}
async fn headers(request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    let h = response.headers_mut();
    h.insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
    h.insert("x-content-type-options", "nosniff".parse().unwrap());
    h.insert("referrer-policy", "no-referrer".parse().unwrap());
    h.insert("content-security-policy","default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'".parse().unwrap());
    response
}
async fn snapshot(State(app): State<App>) -> Json<Value> {
    Json((**app.latest.borrow()).clone())
}
async fn export_metrics(State(app): State<App>) -> Response {
    let value = app.latest.borrow().clone();
    if value["available"] == false {
        return (StatusCode::SERVICE_UNAVAILABLE, "controller unavailable").into_response();
    }
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        metrics(&value),
    )
        .into_response()
}
async fn events(State(app): State<App>) -> Response {
    let Ok(permit) = app.streams.clone().try_acquire_owned() else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    // watch stores one latest sample. Slow clients skip samples without queues.
    let mut previous: Option<Arc<Value>> = None;
    let stream = tokio_stream::wrappers::WatchStream::new(app.latest).map(move |value| {
        let _ = &permit;
        let (kind, data) = if let Some(old) = previous.as_ref() {
            let changed = value
                .as_object()
                .expect("snapshot object")
                .iter()
                .filter(|(key, v)| old.get(*key) != Some(*v))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect::<serde_json::Map<_, _>>();
            ("update", Value::Object(changed))
        } else {
            ("snapshot", (*value).clone())
        };
        previous = Some(value);
        Ok::<_, Infallible>(
            Event::default()
                .event(kind)
                .json_data(data)
                .expect("JSON value"),
        )
    });
    Sse::new(stream)
        .keep_alive(KeepAlive::default().interval(Duration::from_secs(15)))
        .into_response()
}
async fn trace(State(app): State<App>, Path(id): Path<u64>) -> HttpResult {
    app.client
        .fetch(MonitorRequest {
            topic: "trace".into(),
            job_id: id,
            limit: 200,
            ..Default::default()
        })
        .await
        .map(Json)
        .map_err(error)
}
async fn logs(State(app): State<App>, Path(id): Path<u64>) -> HttpResult {
    app.client.logs(id).await.map(Json).map_err(error)
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Paging {
    topic: Option<String>,
    limit: Option<u32>,
    before_job: Option<u64>,
    after_event: Option<u64>,
    after_worker: Option<String>,
    job_id: Option<u64>,
}
async fn query(State(app): State<App>, Query(q): Query<Paging>) -> HttpResult {
    app.client
        .fetch(MonitorRequest {
            topic: q.topic.unwrap_or_else(|| "status".into()),
            job_id: q.job_id.unwrap_or(0),
            worker_id: q.after_worker.unwrap_or_default(),
            limit: q.limit.unwrap_or(100),
            after_event_id: q.after_event.unwrap_or(0),
            before_job_id: q.before_job.unwrap_or(0),
        })
        .await
        .map(Json)
        .map_err(error)
}
async fn mode(
    State(app): State<App>,
    Path((id, mode)): Path<(String, String)>,
    _headers: HeaderMap,
) -> HttpResult {
    let mode = match mode.as_str() {
        "drain" => WorkerMode::Draining,
        "restore" => WorkerMode::Enabled,
        _ => {
            return Err((
                StatusCode::BAD_REQUEST,
                "mode must be drain or restore".into(),
            ));
        }
    };
    app.client.mode(id, mode).await.map(Json).map_err(error)
}
async fn config(State(app): State<App>, Json(config): Json<Config>) -> HttpResult {
    config
        .validate()
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    app.client.configure(config).await.map(Json).map_err(error)
}
