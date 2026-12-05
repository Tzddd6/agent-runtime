//! Multiplexed IPC server loop for the standalone `aios-model-service` binary.

use crate::engine::Engine;
#[cfg(target_os = "linux")]
use crate::protocol::{decode_frame, encode_frame, frame_length};
use crate::protocol::{read_frame, write_frame, ClientFrame, HelloPayload, ServerFrame};
use std::io::{self, BufWriter};
use std::sync::Arc;
use std::time::Duration;
#[cfg(target_os = "linux")]
use tokio::io::{AsyncReadExt, AsyncWriteExt};
#[cfg(target_os = "linux")]
use tokio::net::unix::OwnedReadHalf;
use tokio::sync::mpsc;
use tokio::task::{JoinHandle, JoinSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TransportMode {
    #[cfg(target_os = "linux")]
    UnixStdin,
    StdioPipe,
}

enum Transport {
    #[cfg(target_os = "linux")]
    Unix(std::os::unix::net::UnixStream),
    Stdio(std::fs::File),
}

enum ServerReader {
    #[cfg(target_os = "linux")]
    Socket(OwnedReadHalf),
    Pipe(mpsc::Receiver<ClientFrame>),
}

impl ServerReader {
    async fn next_frame(&mut self) -> io::Result<Option<ClientFrame>> {
        match self {
            #[cfg(target_os = "linux")]
            Self::Socket(reader) => {
                let mut header = [0; 4];
                if reader.read(&mut header[..1]).await? == 0 {
                    return Ok(None);
                }
                reader.read_exact(&mut header[1..]).await?;
                let mut payload = zeroize::Zeroizing::new(vec![0; frame_length(header)?]);
                reader.read_exact(&mut payload).await?;
                decode_frame(&payload).map(Some)
            }
            Self::Pipe(receiver) => Ok(receiver.recv().await),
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
fn open_unix_stdin() -> io::Result<Transport> {
    use std::os::fd::AsFd;
    use std::os::unix::net::UnixStream;

    let owned_fd = io::stdin().as_fd().try_clone_to_owned()?;
    let stream = UnixStream::from(owned_fd);
    stream.local_addr()?;
    stream.set_nonblocking(true)?;
    Ok(Transport::Unix(stream))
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

fn open_transport(mode: TransportMode) -> io::Result<(Transport, &'static str)> {
    match mode {
        #[cfg(target_os = "linux")]
        TransportMode::UnixStdin => Ok((open_unix_stdin()?, "unix-socketpair")),
        TransportMode::StdioPipe => Ok((Transport::Stdio(stdin_file()?), "anon-pipe")),
    }
}

fn start_transport(
    transport: Transport,
    mut responses: mpsc::Receiver<ServerFrame>,
) -> io::Result<(ServerReader, JoinHandle<()>)> {
    match transport {
        #[cfg(target_os = "linux")]
        Transport::Unix(stream) => {
            let (reader, mut writer) = tokio::net::UnixStream::from_std(stream)?.into_split();
            let writer = tokio::spawn(async move {
                while let Some(frame) = responses.recv().await {
                    let Ok(bytes) = encode_frame(&frame) else {
                        break;
                    };
                    if writer.write_all(&bytes).await.is_err() {
                        break;
                    }
                }
                let _ = writer.shutdown().await;
            });
            Ok((ServerReader::Socket(reader), writer))
        }
        Transport::Stdio(mut reader) => {
            let (requests, receiver) = mpsc::channel(8);
            std::thread::Builder::new()
                .name("aios-ms-stdin".into())
                .spawn(move || {
                    while let Ok(Some(frame)) = read_frame::<_, ClientFrame>(&mut reader) {
                        if requests.blocking_send(frame).is_err() {
                            break;
                        }
                    }
                })?;
            let writer = tokio::task::spawn_blocking(move || {
                let mut writer = BufWriter::new(io::stdout());
                while let Some(frame) = responses.blocking_recv() {
                    if write_frame(&mut writer, &frame).is_err() {
                        break;
                    }
                }
            });
            Ok((ServerReader::Pipe(receiver), writer))
        }
    }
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

    let (transport, transport_name) = match open_transport(mode) {
        Ok(parts) => parts,
        Err(_) => {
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

    let hello = ServerFrame::hello(&HelloPayload {
        protocol: 1,
        pid: std::process::id(),
        dumpable,
        transport: transport_name.to_owned(),
    });
    let exit = rt.block_on(async {
        let (responses, receiver) = mpsc::channel(1024);
        let (reader, writer) = match start_transport(transport, receiver) {
            Ok(parts) => parts,
            Err(_) => {
                eprintln!("aios-model-service: failed to initialize transport");
                return 71;
            }
        };
        serve(reader, responses, hello).await;
        let _ = tokio::time::timeout(Duration::from_millis(500), writer).await;
        0
    });
    rt.shutdown_timeout(Duration::from_millis(500));
    std::process::exit(exit);
}

async fn serve(mut reader: ServerReader, responses: mpsc::Sender<ServerFrame>, hello: ServerFrame) {
    let engine = Arc::new(Engine::new());
    if responses.send(hello).await.is_err() {
        return;
    }

    let mut requests = JoinSet::new();
    while let Ok(Some(frame)) = reader.next_frame().await {
        while requests.try_join_next().is_some() {}
        if frame.op == "close" {
            let _ = responses
                .send(ServerFrame::result(
                    frame.id,
                    serde_json::json!({"closed": true}),
                ))
                .await;
            break;
        }
        if frame.op != "complete" {
            if responses.send(engine.control(frame)).await.is_err() {
                break;
            }
            continue;
        }

        // Admission and cancellation registration follow the ordered wire.
        let frame_id = frame.id;
        let completion = match engine.admit(frame) {
            Ok(completion) => completion,
            Err(response) => {
                if responses.send(response).await.is_err() {
                    break;
                }
                continue;
            }
        };
        let engine_ref = Arc::clone(&engine);
        let responses = responses.clone();
        requests.spawn(async move {
            let (delta_tx, mut deltas) = mpsc::channel::<String>(256);
            let forward = async {
                while let Some(delta) = deltas.recv().await {
                    if responses
                        .send(ServerFrame::delta(frame_id, &delta))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            };
            let ((), final_frame) = tokio::join!(forward, engine_ref.run(completion, delta_tx));
            let _ = responses.send(final_frame).await;
        });
    }
    engine.clear();
    requests.shutdown().await;
}
