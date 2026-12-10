//! Hard black box suite for problem 0 and its backing `WheelWorks` pool.
//! This is a separate binary crate that runs the server binary and probes it

use std::{
    io::{Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    process::{Child, Command, Stdio},
    sync::{
        Arc, Barrier,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

const WORKERS: usize = 5;

// ---------------------------------------------------------------------
// Harness

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral port")
        .local_addr()
        .unwrap()
        .port()
}

struct Server {
    child: Child,
    port: u16,
    stderr: Arc<std::sync::Mutex<String>>,
    drain: Option<std::thread::JoinHandle<()>>,
}

impl Server {
    fn start() -> Server {
        for _ in 0..5 {
            let port = free_port();
            let mut child = Command::new(env!("CARGO_BIN_EXE_p00-smoke"))
                .env("PORT", port.to_string())
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .expect("spawn server binary");
            let mut pipe = child.stderr.take().expect("server stderr pipe");
            let stderr = Arc::new(std::sync::Mutex::new(String::new()));
            let sink = Arc::clone(&stderr);
            let drain = std::thread::spawn(move || {
                let mut text = String::new();
                let _ = pipe.read_to_string(&mut text);
                *sink.lock().unwrap() = text;
            });
            let server = Server {
                child,
                port,
                stderr,
                drain: Some(drain),
            };
            if server.ready() {
                return server;
            }
        }
        panic!("server never became ready on a free port");
    }

    fn ready(&self) -> bool {
        for _ in 0..50 {
            let Ok(mut s) = TcpStream::connect(("127.0.0.1", self.port)) else {
                std::thread::sleep(Duration::from_millis(100));
                continue;
            };
            let _ = s.set_read_timeout(Some(Duration::from_millis(200)));
            let _ = s.set_write_timeout(Some(Duration::from_millis(200)));
            if s.write_all(b"ping").is_ok() {
                let mut buf = [0u8; 4];
                if s.read_exact(&mut buf).is_ok() && &buf == b"ping" {
                    return true;
                }
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        false
    }

    fn connect(&self) -> TcpStream {
        let s = TcpStream::connect(("127.0.0.1", self.port)).expect("connect to server");
        s.set_read_timeout(Some(Duration::from_secs(15))).unwrap();
        s.set_write_timeout(Some(Duration::from_secs(15))).unwrap();
        s
    }

    fn stderr_text(&self) -> String {
        self.stderr.lock().unwrap().clone()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if let Some(handle) = self.drain.take() {
            let _ = handle.join();
        }
    }
}

fn random_payload(seed: u32, n: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(2_654_435_761).wrapping_add(1);
    (0..n)
        .map(|_| {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            u8::try_from(state >> 24).unwrap_or(0)
        })
        .collect()
}

fn read_to_eof(s: &mut TcpStream) -> Vec<u8> {
    let mut out = Vec::new();
    let mut buf = [0u8; 8192];
    loop {
        match s.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => out.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => panic!("client read failed: {e}"),
        }
    }
    out
}

fn send_then_half_close(s: &mut TcpStream, data: &[u8]) {
    s.write_all(data).expect("client write");
    s.shutdown(Shutdown::Write).expect("client half close");
}

/// Send everything, half close, read to EOF. Small payloads only.
/// Large payloads deadlock a sequential client, see `concurrent_flow`.
fn checker_flow(server: &Server, payload: &[u8]) -> Vec<u8> {
    let mut s = server.connect();
    send_then_half_close(&mut s, payload);
    read_to_eof(&mut s)
}

/// Large payload flow. A writer thread pushes while we read, otherwise
/// both kernel buffers fill and both sides wait forever.
fn concurrent_flow(server: &Server, payload: &[u8]) -> Vec<u8> {
    let mut reader = server.connect();
    concurrent_on(&mut reader, payload)
}

fn concurrent_on(reader: &mut TcpStream, payload: &[u8]) -> Vec<u8> {
    let mut writer = reader.try_clone().expect("clone stream");
    let data = payload.to_vec();
    let handle = std::thread::spawn(move || {
        writer.write_all(&data).expect("writer thread write");
        writer.shutdown(Shutdown::Write).expect("writer half close");
    });
    let got = read_to_eof(reader);
    handle.join().expect("writer thread panicked");
    got
}

fn assert_echo(got: &[u8], want: &[u8], label: &str) {
    assert_eq!(got.len(), want.len(), "{label}: length mismatch");
    assert!(got == want, "{label}: bytes mismatch at first difference");
}

fn echo_once(server: &Server, token: &[u8]) {
    let mut s = server.connect();
    s.write_all(token).expect("probe write");
    let mut buf = vec![0u8; token.len()];
    s.read_exact(&mut buf).expect("probe read");
    assert_eq!(buf, token, "probe echo");
}

/// Open n clients at a barrier. All must get echo. Proves usable workers.
fn capacity_probe(server: &Server, n: usize) {
    let port = server.port;
    let barrier = Arc::new(Barrier::new(n));
    let mut handles = Vec::new();
    for i in 0..n {
        let barrier = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let mut s = TcpStream::connect(("127.0.0.1", port)).expect("probe connect");
            s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
            s.set_write_timeout(Some(Duration::from_secs(10))).unwrap();
            barrier.wait();
            let token = format!("cap-{i}");
            s.write_all(token.as_bytes()).expect("probe write");
            let mut buf = vec![0u8; token.len()];
            s.read_exact(&mut buf).expect("probe read timed out");
            assert_eq!(buf, token.as_bytes());
        }));
    }
    for h in handles {
        h.join().expect("capacity probe client failed");
    }
}

/// Park all 5 workers. Each holder sends a byte and reads the echo,
/// so the worker is proven busy, not sitting in a backlog.
fn park_all_workers(server: &Server) -> Vec<TcpStream> {
    let mut holders = Vec::new();
    for _ in 0..WORKERS {
        let mut s = server.connect();
        s.write_all(b"h").expect("holder write");
        let mut buf = [0u8; 1];
        s.read_exact(&mut buf).expect("holder echo");
        holders.push(s);
    }
    holders
}

#[cfg(target_os = "linux")]
fn thread_count(pid: u32) -> usize {
    let text = std::fs::read_to_string(format!("/proc/{pid}/status")).expect("read proc status");
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("Threads:") {
            return rest.trim().parse().expect("parse thread count");
        }
    }
    panic!("no Threads line in proc status");
}

// ---------------------------------------------------------------------
// Echo core

#[test]
fn e_empty_then_eof() {
    let srv = Server::start();
    assert_eq!(checker_flow(&srv, b""), Vec::<u8>::new());
}

#[test]
fn e_binary_all_bytes() {
    let srv = Server::start();
    let base: Vec<u8> = (0..=255).collect();
    let payload = base.repeat(40);
    assert_echo(&checker_flow(&srv, &payload), &payload, "all byte values");
}

#[test]
fn e_echo_before_half_close() {
    let srv = Server::start();
    let mut s = srv.connect();
    s.write_all(b"first").unwrap();
    let mut buf = [0u8; 5];
    s.read_exact(&mut buf).expect("echo before EOF");
    assert_eq!(&buf, b"first");
    send_then_half_close(&mut s, b"second");
    assert_eq!(read_to_eof(&mut s), b"second");
}

#[test]
fn e_tiny_fragmented_writes() {
    let srv = Server::start();
    let payload = random_payload(7, 4096);
    let mut s = srv.connect();
    for chunk in payload.chunks(7) {
        s.write_all(chunk).unwrap();
    }
    send_then_half_close(&mut s, b"");
    assert_echo(&read_to_eof(&mut s), &payload, "tiny writes");
}

#[test]
fn e_large_concurrent_10mib() {
    let srv = Server::start();
    let payload = random_payload(11, 10 * 1024 * 1024);
    assert_echo(
        &concurrent_flow(&srv, &payload),
        &payload,
        "10 MiB concurrent",
    );
}

#[test]
fn e_interactive_ping_pong() {
    let srv = Server::start();
    let mut s = srv.connect();
    let start = Instant::now();
    for i in 0..500 {
        let token = [u8::try_from(i % 251).unwrap()];
        s.write_all(&token).unwrap();
        let mut buf = [0u8; 1];
        s.read_exact(&mut buf).expect("ping pong echo");
        assert_eq!(buf, token);
    }
    assert!(
        start.elapsed() < Duration::from_secs(10),
        "500 ping pong rounds took {:?}",
        start.elapsed()
    );
}

// ---------------------------------------------------------------------
// Pool pressure, seen from the network

#[test]
fn w_five_parked_workers_queue_the_sixth() {
    let srv = Server::start();
    let mut holders = park_all_workers(&srv);

    let mut sixth = srv.connect();
    sixth.write_all(b"q").unwrap();
    sixth
        .set_read_timeout(Some(Duration::from_millis(300)))
        .unwrap();
    let mut buf = [0u8; 1];
    let early = sixth.read(&mut buf);
    assert!(
        early.is_err(),
        "sixth client got echo while all workers were parked: {early:?}"
    );

    // Free exactly one worker. The queued client must now be served.
    holders.pop().unwrap();
    sixth
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    sixth
        .read_exact(&mut buf)
        .expect("queued echo after release");
    assert_eq!(buf, [b'q']);
}

#[test]
fn w_trickler_holds_only_one_worker() {
    let srv = Server::start();
    let stop = Arc::new(AtomicBool::new(false));
    let trickler = {
        let mut s = srv.connect();
        let stop = Arc::clone(&stop);
        std::thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                if s.write_all(b"t").is_err() {
                    break;
                }
                let mut buf = [0u8; 1];
                if s.read_exact(&mut buf).is_err() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(100));
            }
        })
    };
    std::thread::sleep(Duration::from_millis(300));
    capacity_probe(&srv, WORKERS - 1);
    stop.store(true, Ordering::SeqCst);
    let _ = trickler.join();
}

#[test]
fn w_slow_reader_holds_only_one_worker() {
    let srv = Server::start();
    let payload = random_payload(21, 1024 * 1024);
    let mut slow = srv.connect();
    // Push 1 MiB from a side thread. This side never reads, so the
    // server worker blocks echoing into a full client buffer.
    let mut writer = slow.try_clone().expect("clone slow stream");
    let data = payload.clone();
    let writer_handle = std::thread::spawn(move || {
        let _ = writer.write_all(&data);
        let _ = writer.shutdown(Shutdown::Write);
    });
    std::thread::sleep(Duration::from_millis(300));
    capacity_probe(&srv, WORKERS - 1);

    // Drain it now so the writer and the worker can finish.
    assert_echo(&read_to_eof(&mut slow), &payload, "slow reader echo");
    writer_handle.join().expect("slow writer panicked");
}

#[test]
fn w_queued_disconnect_then_probe() {
    let srv = Server::start();
    let holders = park_all_workers(&srv);

    let mut queued = srv.connect();
    queued.write_all(b"bye").unwrap();
    drop(queued);

    drop(holders);
    capacity_probe(&srv, WORKERS);
}

#[test]
fn w_twelve_clients_beyond_workers_all_served() {
    let srv = Server::start();
    let port = srv.port;
    let barrier = Arc::new(Barrier::new(12));
    let mut handles = Vec::new();
    for i in 0..12u32 {
        let barrier = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let payload = random_payload(300 + i, 256 * 1024);
            let mut s = TcpStream::connect(("127.0.0.1", port)).expect("connect");
            s.set_read_timeout(Some(Duration::from_secs(15))).unwrap();
            s.set_write_timeout(Some(Duration::from_secs(15))).unwrap();
            barrier.wait();
            let got = concurrent_on(&mut s, &payload);
            assert!(got == payload, "client {i} echo mismatch");
        }));
    }
    for h in handles {
        h.join().expect("overflow client failed");
    }
}

#[test]
fn w_churn_keeps_thread_count_flat() {
    let srv = Server::start();
    echo_once(&srv, b"warmup");
    #[cfg(target_os = "linux")]
    let before = thread_count(srv.child.id());
    for _ in 0..200 {
        let _ = checker_flow(&srv, b"churn");
    }
    capacity_probe(&srv, WORKERS);
    #[cfg(target_os = "linux")]
    {
        let after = thread_count(srv.child.id());
        assert!(
            after <= before + 1,
            "server threads grew from {before} to {after} after churn"
        );
    }
}

// ---------------------------------------------------------------------
// Abuse. Each case must leave all 5 workers usable and panic free.

#[test]
fn a_abrupt_close_mid_echo_then_probe() {
    let srv = Server::start();
    let mut s = srv.connect();
    let data = random_payload(41, 64 * 1024);
    s.write_all(&data).unwrap();
    drop(s);
    std::thread::sleep(Duration::from_millis(200));
    capacity_probe(&srv, WORKERS);
    assert!(
        !srv.stderr_text().contains("panicked"),
        "server panicked: {}",
        srv.stderr_text()
    );
}

#[test]
fn a_connect_close_storm_then_probe() {
    let srv = Server::start();
    for _ in 0..300 {
        drop(srv.connect());
    }
    capacity_probe(&srv, WORKERS);
}

#[test]
fn a_many_idle_then_release_then_probe() {
    let srv = Server::start();
    let mut idles = Vec::new();
    for _ in 0..30 {
        idles.push(srv.connect());
    }
    drop(idles);
    capacity_probe(&srv, WORKERS);
}

// ---------------------------------------------------------------------
// Performance guard. Run alone with: -E 'test(~perf_)'

#[test]
fn perf_throughput_50mib() {
    let srv = Server::start();
    let payload = random_payload(61, 50 * 1024 * 1024);
    let start = Instant::now();
    let got = concurrent_flow(&srv, &payload);
    let elapsed = start.elapsed();
    assert_echo(&got, &payload, "50 MiB");
    assert!(elapsed < Duration::from_secs(20), "50 MiB took {elapsed:?}");
}
