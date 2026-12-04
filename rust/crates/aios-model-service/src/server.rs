//! Multiplexed IPC server loop for the standalone `aios-model-service` binary.

use crate::engine::Engine;
use crate::protocol::{read_frame, write_frame, ClientFrame, HelloPayload, ServerFrame};
use std::io::{self, BufWriter, Read, Write};
use std::sync::mpsc::{self, SyncSender};
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TransportMode {
    #[cfg(target_os = "linux")]
    UnixStdin,
    StdioPipe,
}

enum ServerReader {
    #[cfg(target_os = "linux")]
    Unix(std::os::unix::net::UnixStream),
    Stdio(std::fs::File),
}

impl Read for ServerReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            #[cfg(target_os = "linux")]
            Self::Unix(inner) => inner.read(buf),
            Self::Stdio(inner) => inner.read(buf),
        }
    }
}

enum ServerWriter {
    #[cfg(target_os = "linux")]
    Unix(BufWriter<std::os::unix::net::UnixStream>),
    Stdio(BufWriter<io::Stdout>),
}

impl Write for ServerWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            #[cfg(target_os = "linux")]
            Self::Unix(inner) => inner.write(buf),
            Self::Stdio(inner) => inner.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            #[cfg(target_os = "linux")]
            Self::Unix(inner) => inner.flush(),
            Self::Stdio(inner) => inner.flush(),
        }
    }
}

fn parse_args() -> Result<TransportMode, ()> {
    let mut args = std::env::args_os().skip(1);
    let mut selected: Option<TransportMode> = None;

    while let Some(arg) = args.next() {
        let Some(flag) = arg.to_str() else {
            return Err(());
        };
        if flag != "--transport" || selected.is_some() {
            return Err(());
        }
        let Some(val_os) = args.next() else {
            return Err(());
        };
        let Some(val) = val_os.to_str() else {
            return Err(());
        };
        match val {
            #[cfg(target_os = "linux")]
            "unix-stdin" => selected = Some(TransportMode::UnixStdin),
            "stdio-pipe" => selected = Some(TransportMode::StdioPipe),
            _ => return Err(()),
        }
    }

    Ok(selected.unwrap_or({
        #[cfg(target_os = "linux")]
        {
            TransportMode::UnixStdin
        }
        #[cfg(not(target_os = "linux"))]
        {
            TransportMode::StdioPipe
        }
    }))
}

#[cfg(target_os = "linux")]
fn open_unix_stdin() -> Result<(ServerReader, ServerWriter, &'static str), ()> {
    use std::os::fd::AsFd;
    use std::os::unix::net::UnixStream;

    let owned_fd = io::stdin().as_fd().try_clone_to_owned().map_err(|_| ())?;
    let stream = UnixStream::from(owned_fd);
    if stream.local_addr().is_err() {
        return Err(());
    }
    let writer_stream = stream.try_clone().map_err(|_| ())?;
    Ok((
        ServerReader::Unix(stream),
        ServerWriter::Unix(BufWriter::new(writer_stream)),
        "unix-socketpair",
    ))
}

// Read key-bearing request frames directly into their wiping payload buffer.
// std::io::Stdin and BufReader would retain a second copy in their read-ahead.
fn stdin_file() -> io::Result<std::fs::File> {
    #[cfg(unix)]
    {
        use std::os::fd::AsFd;
        Ok(std::fs::File::from(
            io::stdin().as_fd().try_clone_to_owned()?,
        ))
    }
    #[cfg(windows)]
    {
        use std::os::windows::io::AsHandle;
        Ok(std::fs::File::from(
            io::stdin().as_handle().try_clone_to_owned()?,
        ))
    }
}

fn open_transport(mode: TransportMode) -> Result<(ServerReader, ServerWriter, &'static str), ()> {
    match mode {
        #[cfg(target_os = "linux")]
        TransportMode::UnixStdin => open_unix_stdin(),
        TransportMode::StdioPipe => Ok((
            ServerReader::Stdio(stdin_file().map_err(|_| ())?),
            ServerWriter::Stdio(BufWriter::new(io::stdout())),
            "anon-pipe",
        )),
    }
}

fn spawn_writer_thread(
    mut writer: ServerWriter,
    rx: mpsc::Receiver<ServerFrame>,
) -> std::thread::JoinHandle<()> {
    std::thread::Builder::new()
        .name("aios-ms-writer".to_string())
        .spawn(move || {
            for frame in rx {
                if write_frame(&mut writer, &frame).is_err() {
                    break;
                }
            }
        })
        .unwrap_or_else(|_| {
            eprintln!("aios-model-service: failed to spawn writer thread");
            std::process::exit(71);
        })
}

fn send_frame_blocking(tx: &SyncSender<ServerFrame>, frame: ServerFrame) -> bool {
    tokio::task::block_in_place(|| tx.send(frame)).is_ok()
}

pub fn run_cli() {
    let dumpable = match crate::hardening::enforce_non_dumpable() {
        Ok(val) => val,
        Err(_) => {
            eprintln!("aios-model-service: process hardening failed");
            std::process::exit(70);
        }
    };

    let mode = match parse_args() {
        Ok(mode) => mode,
        Err(()) => {
            eprintln!("aios-model-service: invalid command line arguments");
            std::process::exit(2);
        }
    };

    let (mut reader, writer, transport_name) = match open_transport(mode) {
        Ok(parts) => parts,
        Err(()) => {
            eprintln!("aios-model-service: failed to initialize transport");
            std::process::exit(71);
        }
    };

    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(_) => {
            eprintln!("aios-model-service: failed to initialize runtime");
            std::process::exit(71);
        }
    };

    let engine = Arc::new(Engine::new());
    let (writer_tx, writer_rx) = mpsc::sync_channel::<ServerFrame>(1024);
    let writer_thread = spawn_writer_thread(writer, writer_rx);

    let hello = ServerFrame::hello(&HelloPayload {
        protocol: 1,
        pid: std::process::id(),
        dumpable,
        transport: transport_name.to_string(),
    });
    if writer_tx.send(hello).is_err() {
        rt.shutdown_timeout(Duration::from_millis(500));
        engine.clear();
        drop(writer_tx);
        let _ = writer_thread.join();
        std::process::exit(0);
    }

    while let Ok(Some(frame)) = read_frame::<_, ClientFrame>(&mut reader) {
        if frame.op == "close" {
            let _ = writer_tx.send(ServerFrame::result(
                frame.id,
                serde_json::json!({ "closed": true }),
            ));
            break;
        }
        let frame_id = frame.id;
        if frame.op != "complete" {
            if writer_tx.send(engine.control(frame)).is_err() {
                break;
            }
            continue;
        }

        // Admit, bind the selected profile, and register cancellation before
        // reading another command from this ordered pipe or socket.
        let completion = match engine.admit(frame) {
            Ok(completion) => completion,
            Err(response) => {
                if writer_tx.send(response).is_err() {
                    break;
                }
                continue;
            }
        };
        let engine_ref = Arc::clone(&engine);
        let writer_tx_task = writer_tx.clone();
        rt.spawn(async move {
            let (delta_tx, mut delta_rx) = tokio::sync::mpsc::channel::<String>(256);
            let writer_tx_deltas = writer_tx_task.clone();
            let forward_fut = async move {
                while let Some(delta) = delta_rx.recv().await {
                    if !send_frame_blocking(&writer_tx_deltas, ServerFrame::delta(frame_id, &delta))
                    {
                        break;
                    }
                }
            };
            let ((), final_frame) = tokio::join!(forward_fut, engine_ref.run(completion, delta_tx));
            let _ = send_frame_blocking(&writer_tx_task, final_frame);
        });
    }

    engine.clear();
    rt.shutdown_timeout(Duration::from_millis(500));
    drop(writer_tx);
    let _ = writer_thread.join();
    std::process::exit(0);
}
