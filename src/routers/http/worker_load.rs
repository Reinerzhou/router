use crate::config::PolicyConfig;
use crate::core::http_client::{discard_body, MAX_CONCURRENT_PROBES, MAX_PROBE_BODY_BYTES};
use crate::core::{Worker, WorkerRegistry, WorkerType};
use crate::server::AppContext;
use axum::body::{to_bytes, Body};
use futures_util::{stream, StreamExt};
use reqwest::Client;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::{sync::watch, task::JoinHandle, time::timeout};
use tracing::debug;

const LOAD_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(serde::Deserialize)]
struct WorkerLoad {
    load: isize,
}

async fn fetch_worker_load(client: &Client, worker_url: &str) -> Option<isize> {
    // Bound the entire operation, including a stalled 200 body. Keep a
    // shorter timeout configured on the shared inference client effective.
    let query = async {
        let response = client.get(format!("{worker_url}/get_load")).send().await?;
        if !response.status().is_success() {
            let status = discard_body(response).await;
            anyhow::bail!("HTTP {status}");
        }
        if response
            .content_length()
            .is_some_and(|n| n > MAX_PROBE_BODY_BYTES as u64)
        {
            anyhow::bail!("response exceeds {MAX_PROBE_BODY_BYTES} bytes");
        }
        let body = to_bytes(
            Body::from_stream(response.bytes_stream()),
            MAX_PROBE_BODY_BYTES,
        )
        .await?;
        Ok::<_, anyhow::Error>(serde_json::from_slice::<WorkerLoad>(&body)?.load)
    };
    match timeout(LOAD_TIMEOUT, query).await {
        Ok(Ok(load)) => return Some(load),
        Ok(Err(error)) => debug!("Failed to read load from {worker_url}: {error}"),
        Err(_) => debug!("Load query to {worker_url} timed out"),
    }
    None
}

/// /get_load is host-wide. Preserve the logical @rank keys in policy and API
/// results while issuing only one request per base URL in each round.
pub(super) async fn fetch_worker_loads(
    client: &Client,
    workers: &[Arc<dyn Worker>],
) -> HashMap<String, isize> {
    let mut hosts = HashMap::<String, Vec<String>>::new();
    for worker in workers {
        hosts
            .entry(worker.base_url().trim_end_matches('/').to_owned())
            .or_default()
            .push(worker.url().to_owned());
    }
    let mut queries = stream::iter(hosts)
        .map(|(host, keys)| async move { (keys, fetch_worker_load(client, &host).await) })
        .buffer_unordered(MAX_CONCURRENT_PROBES);
    let mut loads = HashMap::new();
    while let Some((keys, result)) = queries.next().await {
        if let Some(load) = result {
            loads.extend(keys.into_iter().map(|key| (key, load)));
        }
    }
    loads
}

pub(super) enum LoadScope {
    Regular,
    PrefillDecode,
}

impl LoadScope {
    pub(super) fn workers(&self, registry: &WorkerRegistry) -> Vec<Arc<dyn Worker>> {
        registry
            .get_all()
            .into_iter()
            .filter(|worker| match self {
                Self::Regular => matches!(worker.worker_type(), WorkerType::Regular),
                Self::PrefillDecode => matches!(
                    worker.worker_type(),
                    WorkerType::Prefill { .. } | WorkerType::Decode
                ),
            })
            .collect()
    }

    pub(super) fn start_monitor(
        self,
        ctx: &AppContext,
        tx: watch::Sender<HashMap<String, isize>>,
    ) -> Option<Arc<JoinHandle<()>>> {
        let registry = &ctx.policy_registry;
        let config = &ctx.router_config;
        let policies = match self {
            Self::Regular => vec![(registry.get_default_policy(), &config.policy)],
            Self::PrefillDecode => vec![
                (
                    registry.get_prefill_policy(),
                    config.mode.get_prefill_policy(&config.policy),
                ),
                (
                    registry.get_decode_policy(),
                    config.mode.get_decode_policy(&config.policy),
                ),
            ],
        };
        // P/D share a snapshot, so use the shorter requested interval.
        let (policies, intervals): (Vec<_>, Vec<_>) = policies
            .into_iter()
            .filter(|(policy, _)| policy.name() == "power_of_two")
            .map(|(policy, config)| {
                let secs = match config {
                    PolicyConfig::PowerOfTwo {
                        load_check_interval_secs,
                    } => *load_check_interval_secs,
                    // A custom policy may have been injected directly into the registry.
                    _ => ctx.router_config.worker_startup_check_interval_secs,
                };
                (policy, secs)
            })
            .unzip();
        let interval_secs = intervals.into_iter().min()?.max(1);
        let workers = ctx.worker_registry.clone();
        let client = ctx.client.clone();
        Some(Arc::new(tokio::spawn(async move {
            let poll = async {
                loop {
                    let loads = fetch_worker_loads(&client, &self.workers(&workers)).await;
                    // An absent result falls back to the local load counter.
                    // Replace stale entries even on an entirely failed round.
                    for policy in &policies {
                        policy.update_loads(&loads);
                    }
                    if tx.send(loads).is_err() {
                        return;
                    }
                    tokio::time::sleep(Duration::from_secs(interval_secs)).await;
                }
            };
            // Router clones share the receiver. Cancel even while waiting for
            // headers or a body as soon as the last receiver is dropped.
            tokio::select! {
                biased;
                _ = tx.closed() => {}
                _ = poll => {}
            }
        })))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::{BasicWorker, Worker, WorkerType};
    use axum::{body::Body, extract::ConnectInfo, http::StatusCode, routing::get, Router};
    use std::{convert::Infallible, net::SocketAddr, time::Duration};
    use tokio::{net::TcpListener, sync::mpsc, time::sleep};

    // Stagger headers and body so hyper cannot drain the entire response from
    // its read buffer when the caller drops the response after reading status.
    #[tokio::test]
    async fn delayed_probe_bodies_allow_http1_reuse() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (tx, mut peers) = mpsc::unbounded_channel();
        let handler = move |ConnectInfo(peer): ConnectInfo<SocketAddr>, uri: http::Uri| {
            tx.send(peer).unwrap();
            async move {
                let status = match uri.path() {
                    "/health" | "/ok/get_load" => StatusCode::OK,
                    _ => StatusCode::FORBIDDEN,
                };
                let stream = futures::stream::once(async {
                    sleep(Duration::from_millis(10)).await;
                    Ok::<_, Infallible>(r#"{"load":7}"#)
                });
                (status, Body::from_stream(stream))
            }
        };
        let app = Router::new().fallback(get(handler));
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await
            .unwrap();
        });

        let worker = BasicWorker::new(url.clone(), WorkerType::Regular);
        worker.check_health_async().await.unwrap();
        worker.check_health_async().await.unwrap();
        assert_eq!(peers.try_recv().unwrap(), peers.try_recv().unwrap());

        let client = Client::builder().no_proxy().build().unwrap();
        assert_eq!(fetch_worker_load(&client, &url).await, None);
        assert_eq!(
            fetch_worker_load(&client, &format!("{url}/ok")).await,
            Some(7)
        );
        assert_eq!(peers.try_recv().unwrap(), peers.try_recv().unwrap());
        server.abort();
    }

    fn monitor_context() -> Arc<AppContext> {
        let config = crate::config::RouterConfig {
            policy: PolicyConfig::PowerOfTwo {
                load_check_interval_secs: 1,
            },
            ..Default::default()
        };
        let client = Client::builder().no_proxy().build().unwrap();
        Arc::new(AppContext::new(config, client, 64, None, vec![]).unwrap())
    }

    #[tokio::test]
    async fn monitor_tracks_registration_and_queries_each_dp_host_once() {
        use crate::core::DPAwareWorker;
        let ctx = monitor_context();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (hits, mut requests) = mpsc::unbounded_channel();
        let app = Router::new().fallback(get(move |uri: http::Uri| {
            hits.send(uri).unwrap();
            async { r#"{"load":7}"# }
        }));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let (tx, mut rx) = watch::channel(HashMap::new());
        let monitor = LoadScope::Regular.start_monitor(&ctx, tx).unwrap();
        // The registry is initially empty, as in dynamic registration mode.
        timeout(Duration::from_secs(2), rx.changed())
            .await
            .unwrap()
            .unwrap();
        assert!(rx.borrow().is_empty());

        let ids: Vec<_> = (0..4)
            .map(|rank| {
                ctx.worker_registry.register(Arc::new(DPAwareWorker::new(
                    url.clone(),
                    rank,
                    4,
                    WorkerType::Regular,
                )))
            })
            .collect();
        ctx.worker_registry.register(Arc::new(BasicWorker::new(
            format!("{url}/decode"),
            WorkerType::Decode,
        )));
        timeout(Duration::from_secs(3), rx.changed())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rx.borrow().len(), 4);
        for rank in 0..4 {
            assert_eq!(rx.borrow().get(&format!("{url}@{rank}")), Some(&7));
        }
        assert_eq!(requests.try_recv().unwrap().path(), "/get_load");
        for id in ids {
            ctx.worker_registry.remove(&id);
        }
        timeout(Duration::from_secs(3), rx.changed())
            .await
            .unwrap()
            .unwrap();
        assert!(rx.borrow().is_empty());
        assert!(requests.try_recv().is_err());
        drop(rx);
        timeout(Duration::from_secs(1), Arc::try_unwrap(monitor).unwrap())
            .await
            .unwrap()
            .unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn only_last_pd_owner_cancels_in_flight_load_request() {
        use crate::routers::http::pd_router::PdRouterBase;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let ctx = monitor_context();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        ctx.worker_registry.register(Arc::new(BasicWorker::new(
            format!("http://{}", listener.local_addr().unwrap()),
            WorkerType::Decode,
        )));
        let router = PdRouterBase::new(vec![], vec![], &ctx).await.unwrap();
        let other_owner = router.clone();
        drop(router);
        let (mut socket, _) = timeout(Duration::from_secs(2), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let mut buf = [0; b"GET /get_load ".len()];
        timeout(Duration::from_secs(1), socket.read_exact(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buf, b"GET /get_load ");
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{")
            .await
            .unwrap();
        let handle = other_owner.load_monitor_handle.clone().unwrap();
        drop(other_owner);
        timeout(Duration::from_secs(1), Arc::try_unwrap(handle).unwrap())
            .await
            .expect("monitor waited for stalled load response")
            .unwrap();
        timeout(Duration::from_secs(1), socket.read_to_end(&mut Vec::new()))
            .await
            .expect("socket still open")
            .unwrap();
    }

    #[tokio::test]
    async fn load_response_limits_apply_to_fixed_chunked_and_stalled_bodies() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new().fallback(get(|uri: http::Uri| async move {
            let mut data = r#"{"load":9}"#.to_string();
            data.push_str(&" ".repeat(MAX_PROBE_BODY_BYTES - data.len()));
            match uri.path() {
                "/limit/get_load" => Body::from(data),
                "/fixed/get_load" => Body::from(data + " "),
                "/chunked/get_load" => Body::from_stream(stream::iter([
                    Ok::<_, Infallible>(data),
                    Ok(" ".to_string()),
                ])),
                "/stall/get_load" => {
                    Body::from_stream(stream::pending::<Result<String, Infallible>>())
                }
                _ => unreachable!(),
            }
        }));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = Client::builder().no_proxy().build().unwrap();
        assert_eq!(
            fetch_worker_load(&client, &format!("{url}/limit")).await,
            Some(9)
        );
        for path in ["fixed", "chunked", "stall"] {
            let target = format!("{url}/{path}");
            assert_eq!(
                timeout(
                    LOAD_TIMEOUT + Duration::from_secs(2),
                    fetch_worker_load(&client, &target)
                )
                .await
                .unwrap(),
                None,
                "{path}"
            );
        }
        server.abort();
    }
}
