// well this is the start of protohackers challenge 1, and I have no idea what I'm doing.
// this server reads from client till eof "and the client sending part is closed after reading"
// then it waits till we send data back then we need to close the connection when we are done
// we shall support 5 concurrent connections, and we might use a thread pool/worker model to do that.
// the current test harness is much hard than the protohackers black box as it chunks data across multiple rounds
// we need to handle this and read completely till 0 then close , and that might happen with loop ig
// io::copy would do it but it was important for me to understand internals
use common::wheelworks::Pool;
use std::{
    io::{ErrorKind, Read, Write},
    net::{TcpListener, TcpStream},
};

fn run_server(listener: &TcpListener, pool: &Pool) {
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => dispatch_client(stream, pool),
            Err(e) => eprintln!("error in stream {e:?}"),
        }
    }
    //
}

fn dispatch_client(stream: TcpStream, pool: &Pool) {
    pool.execute(move || {
        if let Err(e) = serve_one(stream) {
            eprintln!("client error: {e}");
        }
    });
}

fn serve_one(mut stream: TcpStream) -> std::io::Result<()> {
    // bet buf < data
    let mut buf = [0u8; 8192];
    loop {
        match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                stream.write_all(&buf[..n])?;
                println!("{:?}", &buf[..n]);
            }
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    stream.shutdown(std::net::Shutdown::Write)?;
    Ok(())
}

fn main() -> std::io::Result<()> {
    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(8081);
    let pool = Pool::new(5);
    let listener = TcpListener::bind(format!("0.0.0.0:{port}"))?;

    run_server(&listener, &pool);
    Ok(())
}
