//! HTTP pool settings and best-effort body handling for worker probes.

use crate::config::DEFAULT_POOL_IDLE_TIMEOUT_SECS;
use reqwest::{Client, ClientBuilder, RequestBuilder, Response, StatusCode};
use std::time::Duration;

pub(crate) fn backend_client_builder(idle_secs: u64) -> ClientBuilder {
    if idle_secs == 0 {
        // An absent timeout would keep idle connections indefinitely.
        Client::builder().pool_max_idle_per_host(0)
    } else {
        Client::builder()
            .pool_idle_timeout(Duration::from_secs(idle_secs))
            .pool_max_idle_per_host(500)
    }
}

pub(crate) fn probe_client_builder() -> ClientBuilder {
    // Multiple DP ranks can share one HTTP endpoint.
    backend_client_builder(DEFAULT_POOL_IDLE_TIMEOUT_SECS).pool_max_idle_per_host(1)
}

/// Bound fan-out within each round, independently of the idle pool limits.
pub(crate) const MAX_CONCURRENT_PROBES: usize = 32;
pub(crate) const MAX_PROBE_BODY_BYTES: usize = 64 * 1024;
const DRAIN_TIMEOUT: Duration = Duration::from_millis(100);

/// Preserve the status even if a discarded body is truncated, slow or too large.
/// Reaching EOF lets hyper reuse HTTP/1 connections. Bound the whole drain,
/// including chunked bodies, and never buffer the discarded payload.
pub(crate) async fn discard_body(mut response: Response) -> StatusCode {
    let status = response.status();
    if response
        .content_length()
        .is_some_and(|n| n > MAX_PROBE_BODY_BYTES as u64)
    {
        return status;
    }
    let _ = tokio::time::timeout(DRAIN_TIMEOUT, async {
        let mut remaining = MAX_PROBE_BODY_BYTES;
        while let Ok(Some(chunk)) = response.chunk().await {
            if chunk.len() >= remaining {
                break;
            }
            remaining -= chunk.len();
        }
    })
    .await;
    status
}

pub(crate) async fn send_for_status(request: RequestBuilder) -> reqwest::Result<StatusCode> {
    Ok(discard_body(request.send().await?).await)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use futures_util::{stream, StreamExt};
    use std::io;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::timeout;

    fn response(body: reqwest::Body) -> Response {
        http::Response::builder()
            .status(StatusCode::FORBIDDEN)
            .body(body)
            .unwrap()
            .into()
    }

    #[tokio::test]
    async fn drain_stops_at_chunk_limit_without_polling_the_tail() {
        let chunks = stream::iter([
            Ok::<_, io::Error>(Bytes::from(vec![0; MAX_PROBE_BODY_BYTES / 2])),
            Ok(Bytes::from(vec![0; MAX_PROBE_BODY_BYTES / 2])),
        ])
        .chain(stream::poll_fn(|_| panic!("read past drain limit")));
        let res = response(reqwest::Body::wrap_stream(chunks));
        assert_eq!(discard_body(res).await, StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn stalled_or_broken_body_preserves_status() {
        let stalled = stream::pending::<io::Result<Bytes>>();
        let res = response(reqwest::Body::wrap_stream(stalled));
        let status = timeout(Duration::from_secs(2), discard_body(res))
            .await
            .unwrap();
        assert_eq!(status, StatusCode::FORBIDDEN);

        let broken = stream::iter([Err::<Bytes, _>(io::Error::from(
            io::ErrorKind::UnexpectedEof,
        ))]);
        let res = response(reqwest::Body::wrap_stream(broken));
        assert_eq!(discard_body(res).await, StatusCode::FORBIDDEN);
    }

    async fn reply(socket: &mut TcpStream) {
        let mut headers = Vec::new();
        while !headers.ends_with(b"\r\n\r\n") {
            headers.push(socket.read_u8().await.unwrap());
        }
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn simultaneous_probes_keep_only_one_idle_socket() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let client = probe_client_builder().no_proxy().build().unwrap();
        // Accept both requests before replying so neither can reuse the other.
        let worker = async {
            let (mut a, _) = listener.accept().await.unwrap();
            let (mut b, _) = listener.accept().await.unwrap();
            tokio::join!(reply(&mut a), reply(&mut b));
            (a, b)
        };
        let probe = || send_for_status(client.get(&url));
        let (first, second, (mut a, mut b)) = timeout(Duration::from_secs(5), async {
            tokio::join!(probe(), probe(), worker)
        })
        .await
        .unwrap();
        assert_eq!(first.unwrap(), StatusCode::OK);
        assert_eq!(second.unwrap(), StatusCode::OK);
        // An excess socket is closed on return, before the idle timer fires.
        async fn eof(socket: &mut TcpStream) -> usize {
            socket.read(&mut [0]).await.unwrap()
        }
        let bytes = timeout(Duration::from_secs(1), async {
            tokio::select! {
                n = eof(&mut a) => n,
                n = eof(&mut b) => n,
            }
        })
        .await
        .expect("both probe sockets were retained");
        assert_eq!(bytes, 0);
    }

    // Observe EOF on the worker's socket with the client still alive. Counting
    // process-wide FDs would include sockets opened by other parallel tests.
    #[tokio::test]
    async fn backend_releases_idle_socket_with_and_without_pooling() {
        for idle_secs in [0, 1] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let client = backend_client_builder(idle_secs)
                .no_proxy()
                .build()
                .unwrap();
            let worker = async {
                let (mut socket, _) = listener.accept().await.unwrap();
                reply(&mut socket).await;
                assert_eq!(socket.read(&mut [0]).await.unwrap(), 0);
            };
            let request = send_for_status(client.get(endpoint));
            let deadline = if idle_secs == 0 { 1 } else { 4 };
            let (status, ()) = timeout(Duration::from_secs(deadline), async {
                tokio::join!(request, worker)
            })
            .await
            .expect("worker did not see the idle socket close");
            assert_eq!(status.unwrap(), StatusCode::OK);
        }
    }
}
