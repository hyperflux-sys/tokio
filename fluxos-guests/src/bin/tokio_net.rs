//! tokio's TCP between two VMs. Runs all checks with the runtime of one thread and with the
//! one of many threads.

use hyperflux_fluxos as _;

use std::io::ErrorKind;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::time::timeout;

hyperflux_fluxos::accept_unsupported!(
    fluxos_unsupported_net_lookup_host,
    fluxos_unsupported_process_spawn,
);

const SERVER: Ipv4Addr = Ipv4Addr::new(10, 77, 0, 56);
const NOBODY: Ipv4Addr = Ipv4Addr::new(10, 77, 0, 99);
const PORT: u16 = 8000;
const STOP: u16 = 8001;
const IDLE: usize = 300;
const BUSY: usize = 8;

fn main() {
    let role = std::env::args().nth(1).unwrap();
    let many = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let one = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    match role.as_str() {
        "server" => {
            one.block_on(server());
            println!("server: first part done");
            many.block_on(server());
            println!("server: done");
        }
        "client" => {
            one.block_on(client("one thread"));
            many.block_on(async { tokio::spawn(client("many threads")).await.unwrap() });
            println!("client: all checks passed");
        }
        role => panic!("unknown role {role}"),
    }
}

async fn echo(mut stream: TcpStream) {
    let (mut read, mut write) = stream.split();
    if let Err(error) = tokio::io::copy(&mut read, &mut write).await {
        assert_eq!(error.kind(), ErrorKind::ConnectionReset);
    }
}

async fn server() {
    let stop = TcpListener::bind((Ipv4Addr::UNSPECIFIED, STOP))
        .await
        .unwrap();
    // As many programs do, with a backlog and SO_REUSEADDR.
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_reuseaddr(true).unwrap();
    socket.bind((Ipv4Addr::UNSPECIFIED, PORT).into()).unwrap();
    assert_eq!(socket.local_addr().unwrap().port(), PORT);
    let listener = socket.listen(1024).unwrap();
    println!("server: listening");
    loop {
        tokio::select! {
            _ = stop.accept() => return,
            accepted = listener.accept() => { tokio::spawn(echo(accepted.unwrap().0)); }
        }
    }
}

async fn connect() -> TcpStream {
    // The server starts again between the two parts.
    for _ in 0..1000 {
        match TcpStream::connect((SERVER, PORT)).await {
            Ok(stream) => return stream,
            Err(error) => assert_eq!(error.kind(), ErrorKind::ConnectionRefused),
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("the server does not listen");
}

async fn exchange(stream: &mut TcpStream, number: usize, len: usize) {
    let message: Vec<u8> = (0..len).map(|i| ((i + number) % 251) as u8).collect();
    let (mut read, mut write) = stream.split();
    let mut answer = vec![0; len];
    let (sent, received) = tokio::join!(write.write_all(&message), read.read_exact(&mut answer));
    sent.unwrap();
    received.unwrap();
    assert!(answer == message);
}

async fn client(name: &str) {
    let all = Instant::now();
    connect().await;

    // Errors.
    let refused = TcpStream::connect((SERVER, PORT + 5)).await.unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::ConnectionRefused);
    let limit = Duration::from_millis(50);
    assert!(
        timeout(limit, TcpStream::connect((NOBODY, PORT)))
            .await
            .is_err()
    );
    let nobody = TcpStream::connect((NOBODY, PORT)).await.unwrap_err();
    assert_eq!(nobody.kind(), ErrorKind::HostUnreachable);
    let local = TcpStream::connect((Ipv4Addr::LOCALHOST, PORT))
        .await
        .unwrap_err();
    assert_eq!(local.kind(), ErrorKind::AddrNotAvailable);

    // A socket in steps, and through `std`, as `hyper-util` does it.
    let socket = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
    socket.set_nonblocking(true).unwrap();
    let socket = TcpSocket::from_std_stream(socket.into());
    let server: SocketAddr = (SERVER, PORT).into();
    let mut stream = socket.connect(server).await.unwrap();
    assert_eq!(stream.peer_addr().unwrap(), server);
    stream.set_nodelay(true).unwrap();
    assert!(socket2::SockRef::from(&stream).tcp_nodelay().unwrap());
    exchange(&mut stream, 1, 100).await;
    // Nothing comes, and then the answer.
    assert!(timeout(limit, stream.read_u8()).await.is_err());
    exchange(&mut stream, 2, 5_000_000).await;
    let stream = stream.into_std().unwrap();
    assert!(std::os::fluxos::net::Pollable::nonblocking(&stream));
    let mut stream = TcpStream::from_std(stream).unwrap();
    exchange(&mut stream, 3, 10).await;
    stream.shutdown().await.unwrap();
    assert_eq!(stream.read(&mut [0; 8]).await.unwrap(), 0);

    // Many idle ones and a few busy ones.
    let mut idle = Vec::new();
    for _ in 0..IDLE {
        idle.push(connect().await);
    }
    let start = Instant::now();
    let count = Arc::new(AtomicUsize::new(0));
    let busy: Vec<_> = (0..BUSY)
        .map(|number| {
            let count = Arc::clone(&count);
            tokio::spawn(async move {
                let mut stream = connect().await;
                for round in 0..300 {
                    let len = [1, 64, 3000, 100_000][(round + number) % 4];
                    exchange(&mut stream, round, len).await;
                    count.fetch_add(1, Ordering::Relaxed);
                }
            })
        })
        .collect();
    for task in busy {
        task.await.unwrap();
    }
    assert_eq!(count.load(Ordering::Relaxed), BUSY * 300);
    println!("{name}: busy part {:?}", start.elapsed());
    // All of the idle ones at once.
    let tasks: Vec<_> = idle
        .into_iter()
        .enumerate()
        .map(|(number, mut stream)| {
            tokio::spawn(async move { exchange(&mut stream, number, 2000).await })
        })
        .collect();
    for task in tasks {
        task.await.unwrap();
    }

    // Two tasks on one connection.
    let (mut read, mut write) = connect().await.into_split();
    let writer = tokio::spawn(async move {
        for _ in 0..200 {
            write.write_all(&[7; 20_000]).await.unwrap();
        }
    });
    let mut all_data = Vec::new();
    read.read_to_end(&mut all_data).await.unwrap();
    writer.await.unwrap();
    assert_eq!(all_data.len(), 200 * 20_000);

    drop(TcpStream::connect((SERVER, STOP)).await.unwrap());
    println!("ok: {name}, {:?}", all.elapsed());
}
