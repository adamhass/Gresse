use crate::crdt::*;
#[cfg(feature = "http-timing")]
use crate::http_timing::{Boundary, Span};
use crate::prelude::*;

use crate::http_client::HttpError;
use bytes::Bytes;
use http_body_util::BodyExt;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::server::conn::http1::Builder;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use log::{debug, error, info};
use std::net::SocketAddr;
use std::sync::Arc;
use std::{future::Future, pin::Pin};

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::sync::RwLock;

use std::fmt::Debug;

pub type ClientMutationHandler<T> = Arc<
    dyn Fn(
            <T as CRDT>::Mutation,
        ) -> Pin<Box<dyn Future<Output = <T as CRDT>::ClientResponse> + Send>>
        + Send
        + Sync,
>;

pub async fn launch_http_server<T: CRDT + Send + Sync + 'static + Clone + Debug>(
    address: &ServerAddr,
    crdt: Arc<RwLock<T>>,
    mutation_handler: ClientMutationHandler<T>,
) -> oneshot::Sender<()> {
    let http_listener = TcpListener::bind(address.http())
        .await
        .expect("Failed to bind to http address");

    // Create a shutdown channel
    let (shutdown_sender, shutdown_receiver) = oneshot::channel::<()>();

    tokio::spawn(http_server_loop::<T>(
        http_listener,
        crdt,
        mutation_handler,
        shutdown_receiver,
    ));

    shutdown_sender
}

/// Runs an HTTP service listening for incoming client requests. Queries read
/// shared state directly; mutations are handled in the HTTP data plane by the
/// supplied durable mutation handler. Runs until a shutdown signal is received.
async fn http_server_loop<T: CRDT + Send + Sync + 'static + Clone + Debug>(
    http_listener: TcpListener,
    crdt: Arc<RwLock<T>>,
    mutation_handler: ClientMutationHandler<T>,
    mut shutdown_receiver: oneshot::Receiver<()>,
) {
    info!("running CRDT HTTP server");
    info!(
        "listening for HTTP on {}",
        http_listener.local_addr().unwrap()
    );

    // Enter HTTP Listener event loop with shutdown capability:
    loop {
        let crdt_clone = crdt.clone();
        let mutation_handler_clone = mutation_handler.clone();

        tokio::select! {
            accept_result = http_listener.accept() => {
                match accept_result {
                    Ok((stream, addr)) => {
                        // Spawn a handler for the connection, using immutable reference to db
                        handle_http_connection(stream, addr, crdt_clone, mutation_handler_clone);
                    }
                    Err(e) => {
                        error!("http server accept error: {}", e);
                    }
                }
            }
            _ = &mut shutdown_receiver => {
                info!("http server received shutdown signal");
                break;
            }
        }
    }
    info!("http server shutdown complete");
}

/// Spawns a new handler for each new connection
/// The handler will handle all requests on the connection
fn handle_http_connection<T: CRDT + Send + Sync + 'static + Clone + Debug>(
    stream: TcpStream,
    addr: SocketAddr,
    crdt: Arc<RwLock<T>>,
    mutation_handler: ClientMutationHandler<T>,
) {
    let io = TokioIo::new(stream);
    tokio::spawn(async move {
        let service = service_fn(move |req: Request<Incoming>| {
            handle_request(req, crdt.clone(), mutation_handler.clone())
        });
        if Builder::new().serve_connection(io, service).await.is_err() {
            error!("http server connection error for {}", addr);
        }
    });
}

/// This is our service handler. It receives a Request, routes on its
/// path, and returns a Future of a Response.
async fn handle_request<T: CRDT + Send + Sync + 'static + Clone + Debug>(
    req: Request<Incoming>,
    crdt: Arc<RwLock<T>>,
    mutation_handler: ClientMutationHandler<T>,
) -> Result<Response<Full<Bytes>>, HttpError> {
    #[cfg(feature = "http-timing")]
    let mut timing = Span::start();
    let request = client_req_from_incoming::<T>(
        req,
        #[cfg(feature = "http-timing")]
        &mut timing,
    )
    .await?;
    let response = match request {
        // Queries are handled directly by the HTTP Server
        CRDTClientRequest::<T>::Query(arg) => {
            #[cfg(feature = "http-timing")]
            {
                timing.kind(1);
                timing.stamp(Boundary::LockStart);
            }
            let crdt = crdt.read().await;
            #[cfg(feature = "http-timing")]
            timing.stamp(Boundary::LockAcquired);
            debug!("handling client query request");
            let response = crdt.query(arg);
            #[cfg(feature = "http-timing")]
            timing.stamp(Boundary::QueryDone);
            response
        }
        CRDTClientRequest::<T>::Mutation(mutation) => {
            #[cfg(feature = "http-timing")]
            timing.kind(2);
            debug!("handling client mutation in HTTP data plane");
            mutation_handler(mutation).await
        }
    };
    #[cfg(feature = "http-timing")]
    timing.stamp(Boundary::EncodeStart);
    let response = serde_json::to_string(&response).unwrap();
    #[cfg(feature = "http-timing")]
    timing.stamp(Boundary::EncodeDone);
    let response = Response::new(response.into());
    #[cfg(feature = "http-timing")]
    timing.complete();
    Ok(response)
}

async fn client_req_from_incoming<T: CRDT + Send + Sync + 'static + Clone + Debug>(
    incoming: Request<Incoming>,
    #[cfg(feature = "http-timing")] timing: &mut Span,
) -> Result<CRDTClientRequest<T>, HttpError> {
    let bytes = incoming.into_body().collect().await?.to_bytes();
    #[cfg(feature = "http-timing")]
    timing.stamp(Boundary::BodyDone);
    let request = serde_json::from_slice(&bytes)?;
    #[cfg(feature = "http-timing")]
    timing.stamp(Boundary::DecodeDone);
    Ok(request)
}

#[cfg(all(test, feature = "http-timing"))]
mod timing_tests {
    use super::*;
    use crate::{
        http_timing,
        orset::{ORSet, OrSetMutation, OrSetQuery, OrSetResponse},
    };
    use std::{
        sync::{
            atomic::{AtomicUsize, Ordering},
            Mutex,
        },
        time::Duration,
    };
    static RECORDS: Mutex<Vec<http_timing::Record>> = Mutex::new(Vec::new());
    static CLOCK_READS: AtomicUsize = AtomicUsize::new(0);
    fn clock() -> u64 {
        let mut ts = nix::libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        assert_eq!(
            unsafe { nix::libc::clock_gettime(nix::libc::CLOCK_MONOTONIC, &mut ts) },
            0
        );
        CLOCK_READS.fetch_add(1, Ordering::Release);
        ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64
    }
    fn record(r: http_timing::Record) {
        RECORDS.lock().unwrap().push(r);
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn http_timing_records_lock_wait_and_decode_failure_without_changing_answers() {
        http_timing::install(clock, record).unwrap();
        let mut state = ORSet::<u32>::new();
        state.set_pid(1);
        state.mutate(OrSetMutation::Insert(7)).unwrap();
        let db = Arc::new(RwLock::new(state));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(http_server_loop(
            listener,
            db.clone(),
            Arc::new(|_| Box::pin(async { Ok(OrSetResponse::Acknowledged) })),
            stopped,
        ));
        let (mut client, conn) = hyper::client::conn::http1::handshake(TokioIo::new(
            TcpStream::connect(address).await.unwrap(),
        ))
        .await
        .unwrap();
        let connection = tokio::spawn(conn);
        let request = || {
            Request::post("/")
                .body(Full::new(Bytes::from(
                    serde_json::to_string(&CRDTClientRequest::<ORSet<u32>>::Query(
                        OrSetQuery::Contains(7),
                    ))
                    .unwrap(),
                )))
                .unwrap()
        };
        let body = client
            .send_request(request())
            .await
            .unwrap()
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            serde_json::json!({"Ok":{"Contains":true}})
        );
        assert!(RECORDS.lock().unwrap().is_empty());
        assert_eq!(CLOCK_READS.load(Ordering::Acquire), 0);
        http_timing::enable().unwrap();
        let write_lock = db.write().await;
        let req = request();
        let pending = tokio::spawn(async move {
            let response = client.send_request(req).await.unwrap();
            let body = response.into_body().collect().await.unwrap().to_bytes();
            (client, body)
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while CLOCK_READS.load(Ordering::Acquire) < 4 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        http_timing::disable();
        assert_eq!(http_timing::in_flight(), 1);
        assert!(http_timing::enable().is_err());
        tokio::time::sleep(Duration::from_millis(20)).await;
        drop(write_lock);
        let (mut client, body) = pending.await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            serde_json::json!({"Ok":{"Contains":true}})
        );
        assert_eq!(http_timing::in_flight(), 0);
        let r = RECORDS.lock().unwrap()[0];
        assert!(r.complete);
        assert_eq!(r.kind, 1);
        let times = [
            r.handler_start_ns,
            r.body_done_ns,
            r.decode_done_ns,
            r.lock_start_ns,
            r.lock_acquired_ns,
            r.query_done_ns,
            r.encode_start_ns,
            r.encode_done_ns,
            r.handler_end_ns,
        ];
        assert!(times.windows(2).all(|p| p[0] <= p[1]));
        assert!(r.lock_acquired_ns - r.lock_start_ns >= 20_000_000);
        http_timing::enable().unwrap();
        let bad = Request::post("/")
            .body(Full::new(Bytes::from_static(b"not json")))
            .unwrap();
        assert!(client.send_request(bad).await.is_err());
        http_timing::disable();
        assert_eq!(http_timing::in_flight(), 0);
        let records = RECORDS.lock().unwrap();
        assert_eq!(records.len(), 2);
        assert!(!records[1].complete);
        assert_eq!(records[1].kind, 0);
        assert!(records[1].body_done_ns >= records[1].handler_start_ns);
        assert_eq!(records[1].decode_done_ns, 0);
        drop(records);
        // Dropping a future/span publishes its incomplete timing too.
        http_timing::enable().unwrap();
        drop(Span::start());
        http_timing::disable();
        assert_eq!(http_timing::in_flight(), 0);
        assert!(!RECORDS.lock().unwrap().last().unwrap().complete);
        // A comparison server can move one public span through a blocking
        // worker and back. Closing admission must still wait for its response.
        http_timing::enable().unwrap();
        let mut span = http_timing::Span::start();
        span.kind(1);
        span.stamp(http_timing::Boundary::BodyDone);
        span.stamp(http_timing::Boundary::DecodeDone);
        let mut span = std::thread::spawn(move || {
            span.stamp(http_timing::Boundary::LockStart);
            span.stamp(http_timing::Boundary::LockAcquired);
            span.stamp(http_timing::Boundary::QueryDone);
            span
        }).join().unwrap();
        http_timing::disable();
        assert_eq!(http_timing::in_flight(), 1);
        span.stamp(http_timing::Boundary::EncodeStart);
        span.stamp(http_timing::Boundary::EncodeDone);
        span.complete();
        assert_eq!(http_timing::in_flight(), 0);
        let records = RECORDS.lock().unwrap();
        let r = records.last().unwrap();
        assert!(r.complete);
        assert_eq!(r.kind, 1);
        assert!([r.handler_start_ns, r.body_done_ns, r.decode_done_ns,
            r.lock_start_ns, r.lock_acquired_ns, r.query_done_ns,
            r.encode_start_ns, r.encode_done_ns, r.handler_end_ns]
            .windows(2).all(|p| p[0] <= p[1]));
        drop(records);
        stop.send(()).unwrap();
        task.await.unwrap();
        connection.abort();
    }
}
