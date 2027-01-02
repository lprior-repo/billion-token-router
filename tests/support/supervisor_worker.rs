use std::{
    fs::{self, File, OpenOptions},
    io::{self, BufRead, BufReader, Read, Write},
    os::unix::net::{UnixListener, UnixStream},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

struct Worker {
    generation: u64,
    control: PathBuf,
    log: Mutex<File>,
}

impl Worker {
    fn event(&self, event: &str) {
        let mut log = self.log.lock().unwrap();
        writeln!(log, "{event}").unwrap();
        log.flush().unwrap();
    }

    fn enabled(&self, prefix: &str, token: &str) -> bool {
        self.control.join(format!("{prefix}-{token}")).exists()
    }
}

fn main() {
    if let Err(error) = run() {
        eprintln!("supervisor test worker: {error}");
        std::process::exit(1);
    }
}

fn run() -> io::Result<()> {
    for argument in std::env::args().skip(1) {
        assert!(matches!(
            argument.as_str(),
            "--serve" | "--no-local" | "--redact-pii"
        ));
    }
    let socket = PathBuf::from(std::env::var_os("BTR_WORKER_SOCKET").unwrap());
    let control = PathBuf::from(std::env::var_os("BTR_TEST_CONTROL").unwrap());
    let log_path = PathBuf::from(std::env::var_os("BTR_TEST_WORKER_LOG").unwrap());
    fs::create_dir_all(&control)?;
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_path)?;
    let generation = claim_generation(&control)?;
    let worker = Arc::new(Worker {
        generation,
        control,
        log: Mutex::new(log),
    });
    worker.event(&format!("started {generation}"));
    if worker.control.join(format!("fail-{generation}")).exists() {
        worker.event(&format!("exit {generation}"));
        std::process::exit(86);
    }
    let generation_key = generation.to_string();
    let ready_release = format!("ready-{generation}");
    if worker.enabled("hold-ready", &generation_key)
        && !wait_until(Duration::from_secs(5), || {
            worker.enabled("release", &ready_release)
        })
    {
        worker.event(&format!("ready-timeout {generation}"));
        return Err(io::Error::other(
            "timed out waiting for test readiness release",
        ));
    }
    let listener = UnixListener::bind(&socket)?;
    worker.event(&format!("ready {generation}"));
    for connection in listener.incoming() {
        match connection {
            Ok(stream) => {
                let worker = Arc::clone(&worker);
                thread::spawn(move || {
                    if let Err(error) = serve(worker, stream) {
                        eprintln!("supervisor test worker connection: {error}");
                    }
                });
            }
            Err(error) => worker.event(&format!("accept-error {generation} {error}")),
        }
    }
    Ok(())
}

fn claim_generation(control: &Path) -> io::Result<u64> {
    for generation in 1..1_000 {
        let path = control.join(format!("generation-{generation}.started"));
        match OpenOptions::new().write(true).create_new(true).open(path) {
            Ok(mut file) => {
                writeln!(file, "{}", std::process::id())?;
                file.sync_all()?;
                return Ok(generation);
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::other("too many worker generations"))
}

fn serve(worker: Arc<Worker>, stream: UnixStream) -> io::Result<()> {
    let mut reader = BufReader::new(stream);
    let mut request_line = String::new();
    reader.read_line(&mut request_line)?;
    for _ in 0..100 {
        let mut line = String::new();
        reader.read_line(&mut line)?;
        if line == "\r\n" || line == "\n" || line.is_empty() {
            break;
        }
    }
    let path = request_line.split_whitespace().nth(1).unwrap_or("/");
    if path == "/internal/ready" {
        return empty_response(reader.get_mut(), 200);
    }
    let Some((kind, token)) = path.trim_start_matches('/').split_once('/') else {
        return empty_response(reader.get_mut(), 404);
    };
    worker.event(&format!("request {} {token}", worker.generation));
    match kind {
        "once" => {
            let stream = reader.get_mut();
            headers(stream, 200)?;
            write_chunk(stream, format!("{}:{token}", worker.generation).as_bytes())?;
            write_chunk(stream, b"")?;
            Ok(())
        }
        "stream" => serve_stream(worker, reader, token),
        _ => empty_response(reader.get_mut(), 404),
    }
}

fn serve_stream(
    worker: Arc<Worker>,
    mut reader: BufReader<UnixStream>,
    token: &str,
) -> io::Result<()> {
    let generation = worker.generation;
    {
        let stream = reader.get_mut();
        headers(stream, 200)?;
        write_chunk(stream, format!("{generation}:start:{token}").as_bytes())?;
    }
    worker.event(&format!("stream-start {generation} {token}"));
    if worker.enabled("expect-cancel", token) {
        let cancelled = wait_until(Duration::from_secs(5), || peer_closed(reader.get_ref()));
        if cancelled {
            worker.event(&format!("cancelled {generation} {token}"));
        } else {
            worker.event(&format!("cancel-timeout {generation} {token}"));
        }
        return Ok(());
    }
    let released = wait_until(Duration::from_secs(10), || worker.enabled("release", token));
    if !released {
        worker.event(&format!("release-timeout {generation} {token}"));
        return Ok(());
    }
    let result = {
        let stream = reader.get_mut();
        write_chunk(stream, format!("{generation}:end:{token}").as_bytes())
            .and_then(|()| write_chunk(stream, b""))
    };
    match result {
        Ok(()) => worker.event(&format!("stream-end {generation} {token}")),
        Err(_) => worker.event(&format!("cancelled {generation} {token}")),
    }
    result
}

fn headers(stream: &mut UnixStream, status: u16) -> io::Result<()> {
    write!(
        stream,
        "HTTP/1.1 {status} OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\nContent-Type: text/plain\r\n\r\n"
    )?;
    stream.flush()
}

fn empty_response(stream: &mut UnixStream, status: u16) -> io::Result<()> {
    write!(
        stream,
        "HTTP/1.1 {status} OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    )?;
    stream.flush()
}

fn write_chunk(stream: &mut UnixStream, data: &[u8]) -> io::Result<()> {
    if data.is_empty() {
        stream.write_all(b"0\r\n\r\n")?;
    } else {
        write!(stream, "{:X}\r\n", data.len())?;
        stream.write_all(data)?;
        stream.write_all(b"\r\n")?;
    }
    stream.flush()
}

fn wait_until(limit: Duration, mut condition: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + limit;
    loop {
        if condition() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        thread::sleep(Duration::from_millis(10));
    }
}

fn peer_closed(stream: &UnixStream) -> bool {
    stream.set_nonblocking(true).unwrap();
    let mut byte = [0];
    let mut borrowed = stream;
    let result = borrowed.read(&mut byte);
    stream.set_nonblocking(false).unwrap();
    match result {
        Ok(0) => true,
        Ok(_) => false,
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => false,
        Err(_) => true,
    }
}
