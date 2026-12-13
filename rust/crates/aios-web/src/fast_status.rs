//! A loopback-only status path. Connections outside the supported HTTP subset
//! are passed to Axum with every byte already read replayed in order.

use crate::{is_local_host, is_same_origin, HttpState, Reply, Snapshots, JSON};
use axum::serve::Listener;
use bytes::Bytes;
use std::{
    io,
    net::{Ipv4Addr, SocketAddr, TcpListener as StdListener, TcpStream as StdStream},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::SystemTime,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
};

const BACKLOG: i32 = 4096;
const HEADER_CAPACITY: usize = 1024;

#[derive(Clone, Copy)]
enum StatusRoute {
    Console,
    Kernel,
}

pub(crate) struct FastStatusFrame {
    console: Option<Bytes>,
    kernel: Option<Bytes>,
}

impl FastStatusFrame {
    pub(crate) fn encode(console: Option<&Reply>, kernel: &Reply) -> Self {
        let date = httpdate::fmt_http_date(SystemTime::now());
        let encode = |reply: &Reply| {
            if reply.status != 200 || reply.content_type != JSON || reply.download_name.is_some() {
                return None;
            }
            let header = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: {JSON}\r\ncontent-length: {}\r\ncache-control: no-store\r\nx-content-type-options: nosniff\r\nconnection: close\r\ndate: {date}\r\n\r\n",
                reply.body.len()
            );
            let mut response = Vec::with_capacity(header.len() + reply.body.len());
            response.extend_from_slice(header.as_bytes());
            response.extend_from_slice(&reply.body);
            Some(Bytes::from(response))
        };
        Self {
            console: console.and_then(encode),
            kernel: encode(kernel),
        }
    }

    fn response(&self, route: StatusRoute) -> Option<&Bytes> {
        match route {
            StatusRoute::Console => self.console.as_ref(),
            StatusRoute::Kernel => self.kernel.as_ref(),
        }
    }
}

fn status_request(bytes: &[u8], port: &str) -> Option<StatusRoute> {
    let mut lines = std::str::from_utf8(bytes)
        .ok()?
        .strip_suffix("\r\n\r\n")?
        .split("\r\n");
    let route = match lines.next()? {
        "GET /api/status HTTP/1.1" => StatusRoute::Console,
        "GET /core/status HTTP/1.1" => StatusRoute::Kernel,
        _ => return None,
    };
    let mut host = None;
    let mut origin = None;
    let mut fields = 0_u8;
    const CLOSE: u8 = 1 << 2;
    for line in lines {
        let (name, raw_value) = line.split_once(':')?;
        if !raw_value
            .bytes()
            .all(|byte| byte == b'\t' || (b' '..=b'~').contains(&byte))
        {
            return None;
        }
        let value = raw_value.trim_matches([' ', '\t']);
        let field = if name.eq_ignore_ascii_case("host") {
            host = Some(value);
            1
        } else if name.eq_ignore_ascii_case("origin") {
            origin = Some(value);
            1 << 1
        } else if name.eq_ignore_ascii_case("connection") && value.eq_ignore_ascii_case("close") {
            CLOSE
        } else if name.eq_ignore_ascii_case("accept") {
            1 << 3
        } else if name.eq_ignore_ascii_case("user-agent") {
            1 << 4
        } else if name.eq_ignore_ascii_case("content-length") && value == "0" {
            1 << 5
        } else {
            return None;
        };
        if fields & field != 0 {
            return None;
        }
        fields |= field;
    }
    let host = host?;
    (fields & CLOSE != 0
        && is_local_host(host, port)
        && origin.is_none_or(|origin| is_same_origin(origin, host)))
    .then_some(route)
}

pub(crate) fn bind(port: u16, shards: usize) -> io::Result<Vec<StdListener>> {
    #[cfg(target_os = "linux")]
    {
        use socket2::{Domain, Protocol, Socket, Type};
        let mut listeners = Vec::with_capacity(shards);
        let mut addr = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
        for shard in 0..shards {
            let socket = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP))?;
            socket.set_reuse_address(true)?;
            if shard > 0 {
                socket.set_reuse_port(true)?;
            }
            socket.set_nonblocking(true)?;
            socket.bind(&addr.into())?;
            // The initial bind must reject an existing service on this port.
            // Joining the reuse group is reserved for this server's later shards.
            if shard == 0 && shards > 1 {
                socket.set_reuse_port(true)?;
            }
            socket.set_tcp_nodelay(true)?;
            linux::defer_accept(&socket)?;
            socket.listen(BACKLOG)?;
            let listener: StdListener = socket.into();
            addr = listener.local_addr()?;
            listeners.push(listener);
        }
        Ok(listeners)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = shards;
        let listener = StdListener::bind((Ipv4Addr::LOCALHOST, port))?;
        listener.set_nonblocking(true)?;
        Ok(vec![listener])
    }
}

pub(crate) struct FastListener {
    addr: SocketAddr,
    #[cfg(target_os = "linux")]
    fallback: tokio::sync::mpsc::Receiver<Incoming>,
    #[cfg(target_os = "linux")]
    acceptors: Vec<linux::Acceptor>,
    #[cfg(not(target_os = "linux"))]
    listener: tokio::net::TcpListener,
}

impl FastListener {
    pub(crate) fn start(listeners: Vec<StdListener>, state: Arc<HttpState>) -> io::Result<Self> {
        #[cfg(target_os = "linux")]
        let shards = listeners.len();
        let mut listeners = listeners.into_iter();
        let first = listeners
            .next()
            .ok_or_else(|| io::Error::other("no HTTP listener"))?;
        let addr = first.local_addr()?;
        #[cfg(target_os = "linux")]
        {
            let (tx, fallback) = tokio::sync::mpsc::channel(256);
            let mut listener = Self {
                addr,
                fallback,
                acceptors: Vec::with_capacity(shards),
            };
            for (shard, socket) in std::iter::once(first).chain(listeners).enumerate() {
                listener.acceptors.push(linux::Acceptor::start(
                    shard,
                    socket,
                    state.clone(),
                    tx.clone(),
                )?);
            }
            Ok(listener)
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = state;
            Ok(Self {
                addr,
                listener: tokio::net::TcpListener::from_std(first)?,
            })
        }
    }
}

impl Listener for FastListener {
    type Io = ReplayStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        #[cfg(target_os = "linux")]
        {
            while let Some(incoming) = self.fallback.recv().await {
                let addr = incoming.addr;
                match incoming.into_stream() {
                    Ok(io) => return (io, addr),
                    Err(err) => eprintln!("aios-web could not register fallback socket: {err}"),
                }
            }
            std::future::pending().await
        }
        #[cfg(not(target_os = "linux"))]
        {
            let (stream, addr) = Listener::accept(&mut self.listener).await;
            let _ = stream.set_nodelay(true);
            (
                ReplayStream {
                    stream,
                    prefix: [0; HEADER_CAPACITY],
                    position: 0,
                    length: 0,
                },
                addr,
            )
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        Ok(self.addr)
    }
}

#[cfg(target_os = "linux")]
impl Drop for FastListener {
    fn drop(&mut self) {
        // Wake acceptors applying fallback-channel backpressure before joining.
        self.fallback.close();
        self.acceptors.clear();
    }
}

#[cfg(target_os = "linux")]
struct Incoming {
    stream: StdStream,
    addr: SocketAddr,
    prefix: [u8; HEADER_CAPACITY],
    length: usize,
}

#[cfg(target_os = "linux")]
impl Incoming {
    fn into_stream(self) -> io::Result<ReplayStream> {
        Ok(ReplayStream {
            stream: TcpStream::from_std(self.stream)?,
            prefix: self.prefix,
            position: 0,
            length: self.length,
        })
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use rustix::{
        buffer::spare_capacity,
        event::{epoll, eventfd, EventfdFlags},
        io::{Errno, Result},
        net::{acceptfrom_with, SocketFlags},
    };
    use std::{
        io::{Read, Write},
        net::Shutdown,
        os::fd::{AsRawFd, OwnedFd},
        thread::{self, JoinHandle},
        time::Duration,
    };
    use tokio::sync::mpsc::Sender;

    const LISTENER: u64 = 0;
    const SHUTDOWN: u64 = 1;
    const FIRST_SLOT: u64 = 2;
    const ACCEPT_BUDGET: usize = 64;
    const PENDING_CAPACITY: usize = 32;

    /// Linux can wake an HTTP acceptor once the peer has sent request bytes.
    /// The bounded kernel timeout preserves normal handling of idle sockets.
    #[allow(unsafe_code)]
    pub(super) fn defer_accept(socket: &socket2::Socket) -> io::Result<()> {
        let seconds: libc::c_int = 1;
        // SAFETY: socket is live, and setsockopt reads exactly one initialized int.
        let result = unsafe {
            libc::setsockopt(
                socket.as_raw_fd(),
                libc::IPPROTO_TCP,
                libc::TCP_DEFER_ACCEPT,
                std::ptr::from_ref(&seconds).cast(),
                std::mem::size_of_val(&seconds) as libc::socklen_t,
            )
        };
        if result == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    pub(super) struct Acceptor {
        signal: Arc<OwnedFd>,
        thread: Option<JoinHandle<()>>,
    }

    impl Acceptor {
        pub(super) fn start(
            shard: usize,
            listener: StdListener,
            state: Arc<HttpState>,
            fallback: Sender<Incoming>,
        ) -> io::Result<Self> {
            let signal = Arc::new(eventfd(0, EventfdFlags::CLOEXEC | EventfdFlags::NONBLOCK)?);
            let port = epoll::create(epoll::CreateFlags::CLOEXEC)?;
            epoll::add(
                &port,
                signal.as_ref(),
                event(SHUTDOWN),
                epoll::EventFlags::IN,
            )?;
            epoll::add(&port, &listener, event(LISTENER), epoll::EventFlags::IN)?;
            let shutdown = signal.clone();
            let thread = thread::Builder::new()
                .name(format!("aios-accept-{shard}"))
                .spawn(move || {
                    // Keep the eventfd registered and live until the accept loop exits.
                    let _shutdown = shutdown;
                    drop(state.snapshots.load_full());
                    let mut sockets = AcceptLoop {
                        port,
                        listener,
                        state,
                        fallback,
                        pending: std::array::from_fn(|_| None),
                        free: u32::MAX,
                        fast: aios_storage::optimization_enabled("B6"),
                    };
                    if let Err(err) = sockets.serve() {
                        eprintln!("aios-web acceptor {shard} stopped: {err}");
                    }
                })?;
            Ok(Self {
                signal,
                thread: Some(thread),
            })
        }
    }

    impl Drop for Acceptor {
        fn drop(&mut self) {
            while rustix::io::write(self.signal.as_ref(), &1u64.to_ne_bytes()) == Err(Errno::INTR) {
            }
            if let Some(thread) = self.thread.take() {
                let _ = thread.join();
            }
        }
    }

    fn event(token: u64) -> epoll::EventData {
        epoll::EventData::new_u64(token)
    }

    struct AcceptLoop {
        port: OwnedFd,
        listener: StdListener,
        state: Arc<HttpState>,
        fallback: Sender<Incoming>,
        pending: [Option<Connection>; PENDING_CAPACITY],
        free: u32,
        fast: bool,
    }

    const _: () = assert!(PENDING_CAPACITY == u32::BITS as usize);

    impl AcceptLoop {
        fn serve(&mut self) -> Result<()> {
            let mut ready = Vec::with_capacity(PENDING_CAPACITY + 2);
            loop {
                match epoll::wait(&self.port, spare_capacity(&mut ready), None) {
                    Ok(_) => {}
                    Err(Errno::INTR) => continue,
                    Err(err) => return Err(err),
                }
                if ready.iter().any(|event| event.data.u64() == SHUTDOWN) {
                    return Ok(());
                }
                for event in ready.drain(..) {
                    let token = event.data.u64();
                    if token == LISTENER {
                        self.accept_ready()?;
                    } else {
                        let index = (token - FIRST_SLOT) as usize;
                        if let Some(connection) = self.pending[index].take() {
                            self.free |= 1 << index;
                            self.drive(connection, index, true)?;
                        }
                    }
                }
            }
        }

        fn accept_ready(&mut self) -> Result<()> {
            for _ in 0..ACCEPT_BUDGET {
                let (fd, addr) = match acceptfrom_with(
                    &self.listener,
                    SocketFlags::NONBLOCK | SocketFlags::CLOEXEC,
                ) {
                    Ok(accepted) => accepted,
                    Err(Errno::AGAIN) => return Ok(()),
                    Err(Errno::INTR | Errno::CONNABORTED | Errno::CONNRESET) => continue,
                    Err(Errno::MFILE | Errno::NFILE | Errno::NOBUFS | Errno::NOMEM) => {
                        thread::sleep(Duration::from_millis(2));
                        return Ok(());
                    }
                    Err(err) => return Err(err),
                };
                let Some(addr) = addr
                    .and_then(|addr| SocketAddr::try_from(addr).ok())
                    .filter(SocketAddr::is_ipv4)
                else {
                    continue;
                };
                let connection = Connection {
                    input: Incoming {
                        stream: StdStream::from(fd),
                        addr,
                        prefix: [0; HEADER_CAPACITY],
                        length: 0,
                    },
                    response: None,
                };
                let available = if self.fast {
                    (self.free != 0).then(|| self.free.trailing_zeros() as usize)
                } else {
                    self.pending.iter().position(Option::is_none)
                };
                if let Some(index) = available {
                    self.drive(connection, index, false)?;
                } else {
                    let _ = self.fallback.blocking_send(connection.input);
                }
            }
            Ok(())
        }

        fn drive(
            &mut self,
            mut connection: Connection,
            slot: usize,
            registered: bool,
        ) -> Result<()> {
            match connection.advance(&self.state, self.fast) {
                Disposition::Done => {}
                Disposition::Fallback => {
                    if registered {
                        epoll::delete(&self.port, &connection.input.stream)?;
                    }
                    let _ = self.fallback.blocking_send(connection.input);
                }
                Disposition::Pending(interest) => {
                    let tag = event(FIRST_SLOT + slot as u64);
                    if registered {
                        epoll::modify(&self.port, &connection.input.stream, tag, interest)?;
                    } else {
                        epoll::add(&self.port, &connection.input.stream, tag, interest)?;
                    }
                    self.free &= !(1 << slot);
                    self.pending[slot] = Some(connection);
                }
            }
            Ok(())
        }
    }

    struct Connection {
        input: Incoming,
        response: Option<ResponseWrite>,
    }

    struct ResponseWrite {
        snapshot: Arc<Snapshots>,
        route: StatusRoute,
        written: usize,
    }

    enum Disposition {
        Fallback,
        Done,
        Pending(epoll::EventFlags),
    }

    impl Connection {
        fn advance(&mut self, state: &HttpState, fast: bool) -> Disposition {
            let mut stream = &self.input.stream;
            if self.response.is_none() {
                match stream.read(&mut self.input.prefix) {
                    Ok(n) if n > 0 => self.input.length = n,
                    Err(err)
                        if err.kind() == io::ErrorKind::WouldBlock
                            || err.kind() == io::ErrorKind::Interrupted =>
                    {
                        return Disposition::Pending(epoll::EventFlags::IN);
                    }
                    _ => return Disposition::Done,
                }
                let request = &self.input.prefix[..self.input.length];
                let Some(route) = status_request(request, &state.port_text) else {
                    return Disposition::Fallback;
                };
                self.response = Some(if fast {
                    // No Arc refcount traffic when the common one-write response
                    // completes immediately. A partial write pins the exact same
                    // frame, even if a refresh occurs before the EPOLLOUT event.
                    let guard = state.snapshots.load();
                    let Some(response) = guard.fast.response(route) else {
                        return Disposition::Fallback;
                    };
                    let written = match stream.write(response) {
                        Ok(n) if n == response.len() => {
                            let _ = stream.shutdown(Shutdown::Write);
                            return Disposition::Done;
                        }
                        Ok(0) => return Disposition::Done,
                        Ok(n) => n,
                        Err(err)
                            if matches!(
                                err.kind(),
                                io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
                            ) =>
                        {
                            0
                        }
                        Err(_) => return Disposition::Done,
                    };
                    ResponseWrite {
                        snapshot: arc_swap::Guard::into_inner(guard),
                        route,
                        written,
                    }
                } else {
                    let snapshot = state.snapshots.load_full();
                    if snapshot.fast.response(route).is_none() {
                        return Disposition::Fallback;
                    }
                    ResponseWrite {
                        snapshot,
                        route,
                        written: 0,
                    }
                });
            }
            let Some(write) = &mut self.response else {
                return Disposition::Done;
            };
            let Some(response) = write.snapshot.fast.response(write.route) else {
                return Disposition::Done;
            };
            while write.written < response.len() {
                match stream.write(&response[write.written..]) {
                    Ok(0) => return Disposition::Done,
                    Ok(n) => write.written += n,
                    Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                    Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                        return Disposition::Pending(epoll::EventFlags::OUT)
                    }
                    Err(_) => return Disposition::Done,
                }
            }
            let _ = stream.shutdown(Shutdown::Write);
            Disposition::Done
        }
    }
}

pub(crate) struct ReplayStream {
    stream: TcpStream,
    prefix: [u8; HEADER_CAPACITY],
    position: usize,
    length: usize,
}

impl AsyncRead for ReplayStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        dst: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.position < self.length {
            let end = self.length.min(self.position + dst.remaining());
            dst.put_slice(&self.prefix[self.position..end]);
            self.position = end;
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.stream).poll_read(cx, dst)
    }
}

impl AsyncWrite for ReplayStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write_vectored(cx, bufs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_unambiguous_local_http11_status_requests_take_fast_path() {
        let valid = |target, extra| {
            let request = format!(
                "GET {target} HTTP/1.1\r\nHost: LocalHost:9999\r\nConnection: close\r\n{extra}\r\n"
            );
            status_request(request.as_bytes(), "9999")
        };
        assert!(matches!(
            valid("/api/status", "Origin: http://localhost:9999\r\n"),
            Some(StatusRoute::Console)
        ));
        assert!(matches!(
            valid("/core/status", "Accept: application/json\r\n"),
            Some(StatusRoute::Kernel)
        ));
        for headers in [
            "Origin: http://localhost:9998\r\n",
            "Origin: https://localhost:9999\r\n",
            "Origin: http://127.0.0.1:9999\r\n",
            "Host: example.invalid\r\n",
            "Content-Length: 1\r\n",
            "Transfer-Encoding: chunked\r\n",
            "Upgrade: websocket\r\n",
            "Accept : application/json\r\n",
            "Accept: application/json\nConnection: keep-alive\r\n",
        ] {
            assert!(valid("/api/status", headers).is_none(), "{headers:?}");
        }
        assert!(valid("/api/status?test=1", "").is_none());
        assert!(valid(
            "/api/status",
            "Origin: http://localhost:9999\r\nOrigin: http://evil.invalid\r\n"
        )
        .is_none());
        assert!(status_request(
            b"GET /api/status HTTP/1.1\r\nHost: example.invalid:9999\r\nConnection: close\r\n\r\n",
            "9999"
        )
        .is_none());
        assert!(status_request(
            b"GET /api/status HTTP/1.1\r\nHost: localhost:9999\r\n\r\n",
            "9999"
        )
        .is_none());
    }
}
