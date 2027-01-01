//! axum in one VM and reqwest in another.

use fluxos_c_library as _;
use hyperflux_fluxos as _;

use axum::extract::{Path, State};
use axum::routing::{get, post};
use axum::{Json, Router};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Notify;

hyperflux_fluxos::accept_unsupported!(
    fluxos_unsupported_net_lookup_host,
    fluxos_unsupported_process_spawn,
    fluxos_unsupported_net_set_keepalive,
    fluxos_unsupported_net_set_linger,
    fluxos_unsupported_net_buffer_size,
);

const SERVER: &str = "http://10.77.0.64:8000";

fn main() {
    let role = std::env::args().nth(1).unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        match role.as_str() {
            "server" => server().await,
            _ => client().await,
        }
    });
}

async fn server() {
    let stop = Arc::new(Notify::new());
    let app = Router::new()
        .route(
            "/hello/{name}",
            get(|Path(name): Path<String>| async move { format!("hello {name}") }),
        )
        .route(
            "/sum",
            post(|Json(numbers): Json<Vec<u64>>| async move { Json(numbers.iter().sum::<u64>()) }),
        )
        .route(
            "/stop",
            post(|State(stop): State<Arc<Notify>>| async move { stop.notify_one() }),
        )
        .with_state(Arc::clone(&stop));
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    println!("server: listening");
    axum::serve(listener, app)
        .with_graceful_shutdown(async move { stop.notified().await })
        .await
        .unwrap();
    println!("server: done");
}

async fn client() {
    let client = reqwest::Client::new();
    let start = Instant::now();
    let tasks: Vec<_> = (0..20)
        .map(|number| {
            let client = client.clone();
            tokio::spawn(async move {
                for round in 0..50 {
                    let name = format!("{number}-{round}");
                    let text = client
                        .get(format!("{SERVER}/hello/{name}"))
                        .send()
                        .await
                        .unwrap()
                        .text()
                        .await
                        .unwrap();
                    assert_eq!(text, format!("hello {name}"));
                }
                let numbers: Vec<u64> = (0..50_000).collect();
                let sum: u64 = client
                    .post(format!("{SERVER}/sum"))
                    .json(&numbers)
                    .send()
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                assert_eq!(sum, numbers.iter().sum::<u64>());
            })
        })
        .collect();
    for task in tasks {
        task.await.unwrap();
    }
    println!("1020 requests in {:?}", start.elapsed());
    let refused = client
        .get("http://10.77.0.64:8009/")
        .timeout(Duration::from_secs(5))
        .send()
        .await
        .unwrap_err();
    assert!(refused.is_connect(), "{refused:?}");
    client.post(format!("{SERVER}/stop")).send().await.unwrap();
    println!("client: all checks passed");
}
