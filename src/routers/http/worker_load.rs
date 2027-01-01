use crate::core::http_client::discard_body;
use reqwest::Client;
use tracing::debug;

/// Shared by explicit load queries and polling in regular and P/D routing.
pub(super) async fn fetch_worker_load(client: &Client, worker_url: &str) -> Option<isize> {
    let response = match client.get(format!("{worker_url}/get_load")).send().await {
        Ok(response) if response.status().is_success() => response,
        Ok(response) => {
            let status = discard_body(response).await;
            debug!("Worker {worker_url} returned non-success status: {status}");
            return None;
        }
        Err(e) => {
            debug!("Failed to get load from {worker_url}: {e}");
            return None;
        }
    };
    match response.json::<serde_json::Value>().await {
        Ok(data) => data.get("load")?.as_i64().map(|load| load as isize),
        Err(e) => {
            debug!("Failed to read load response from {worker_url}: {e}");
            None
        }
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
}
