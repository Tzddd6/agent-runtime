//! One-descriptor IPC messages on Linux Unix sockets with peer verification.

#![allow(unsafe_code)]

use std::io;
use std::mem::{size_of, size_of_val, zeroed};
use std::os::fd::{AsRawFd, BorrowedFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::ptr;
use std::time::{Duration, Instant};

const FRAME_BYTE: u8 = 1;
// Large enough to detect and close extra descriptors, with native alignment
// for cmsghdr. The kernel closes descriptors beyond a truncated control buffer.
const CONTROL_WORDS: usize = 16;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PeerCredentials {
    pub pid: u32,
    pub uid: u32,
    pub gid: u32,
}

pub fn peer_credentials(stream: &UnixStream) -> io::Result<PeerCredentials> {
    // SAFETY: zero is a valid initial representation for the ucred fields.
    let mut raw: libc::ucred = unsafe { zeroed() };
    let mut length = size_of::<libc::ucred>() as libc::socklen_t;
    // SAFETY: both out-parameters are writable for the lengths reported here.
    let status = unsafe {
        libc::getsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&mut raw as *mut libc::ucred).cast(),
            &mut length,
        )
    };
    if status < 0 {
        return Err(io::Error::last_os_error());
    }
    if length as usize != size_of::<libc::ucred>() || raw.pid <= 0 {
        return Err(invalid("Missing Unix socket peer credentials"));
    }
    Ok(PeerCredentials {
        pid: raw.pid as u32,
        uid: raw.uid,
        gid: raw.gid,
    })
}

pub fn accept_with_timeout(listener: &UnixListener, timeout: Duration) -> io::Result<UnixStream> {
    listener.set_nonblocking(true)?;
    let deadline = Instant::now()
        .checked_add(timeout)
        .ok_or_else(|| invalid("Invalid socket deadline"))?;
    loop {
        match listener.accept() {
            Ok((socket, _)) => return Ok(socket),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
        let Some(left) = deadline.checked_duration_since(Instant::now()) else {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "Context descriptor was not offered",
            ));
        };
        let milliseconds = left.as_millis().saturating_add(1).min(i32::MAX as u128) as i32;
        let mut item = libc::pollfd {
            fd: listener.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: the single pollfd is writable and listener remains live for the call.
        let ready = unsafe { libc::poll(&mut item, 1, milliseconds) };
        if ready < 0 {
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(error);
            }
        }
    }
}

pub fn send_fd(stream: &UnixStream, fd: BorrowedFd<'_>, peer: PeerCredentials) -> io::Result<()> {
    verify_peer(stream, peer)?;
    let mut control = [0usize; CONTROL_WORDS];
    let mut frame = FRAME_BYTE;
    let mut iov = libc::iovec {
        iov_base: (&mut frame as *mut u8).cast(),
        iov_len: 1,
    };
    let mut message = descriptor_message(&mut iov, &mut control);
    // SAFETY: CMSG_SPACE(CMSG_LEN) for one RawFd fits the aligned control buffer.
    // sendmsg only borrows the socket, the frame, and the descriptor during this call.
    let count = unsafe {
        message.msg_controllen = libc::CMSG_SPACE(size_of::<RawFd>() as u32) as usize;
        let header = libc::CMSG_FIRSTHDR(&message);
        (*header).cmsg_level = libc::SOL_SOCKET;
        (*header).cmsg_type = libc::SCM_RIGHTS;
        (*header).cmsg_len = libc::CMSG_LEN(size_of::<RawFd>() as u32) as usize;
        ptr::write_unaligned(libc::CMSG_DATA(header).cast::<RawFd>(), fd.as_raw_fd());
        interrupted_retry(|| libc::sendmsg(stream.as_raw_fd(), &message, libc::MSG_NOSIGNAL))?
    };
    if count == 1 {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::WriteZero,
            "Descriptor frame was not sent",
        ))
    }
}

pub fn receive_fd(stream: &UnixStream, peer: PeerCredentials) -> io::Result<OwnedFd> {
    verify_peer(stream, peer)?;
    let mut control = [0usize; CONTROL_WORDS];
    let mut frame = 0u8;
    let mut iov = libc::iovec {
        iov_base: (&mut frame as *mut u8).cast(),
        iov_len: 1,
    };
    let mut message = descriptor_message(&mut iov, &mut control);
    // SAFETY: recvmsg writes into the live iov and aligned control buffer.
    let count = unsafe {
        interrupted_retry(|| {
            libc::recvmsg(stream.as_raw_fd(), &mut message, libc::MSG_CMSG_CLOEXEC)
        })?
    };
    let mut descriptors = Vec::new();
    // SAFETY: the control structure was filled by the kernel; the CMSG macros
    // stay within msg_controllen. Adopt each transferred descriptor even in a
    // malformed application frame, so it is closed on every error path.
    unsafe {
        let mut header = libc::CMSG_FIRSTHDR(&message);
        while !header.is_null() {
            if (*header).cmsg_level == libc::SOL_SOCKET && (*header).cmsg_type == libc::SCM_RIGHTS {
                let offset = libc::CMSG_LEN(0) as usize;
                let data = libc::CMSG_DATA(header).cast::<RawFd>();
                let field_bytes = (*header).cmsg_len.saturating_sub(offset);
                for i in 0..field_bytes / size_of::<RawFd>() {
                    descriptors.push(OwnedFd::from_raw_fd(ptr::read_unaligned(data.add(i))));
                }
            }
            header = libc::CMSG_NXTHDR(&message, header);
        }
    }
    if count != 1
        || frame != FRAME_BYTE
        || message.msg_flags & libc::MSG_CTRUNC != 0
        || descriptors.len() != 1
    {
        return Err(invalid("Invalid Unix socket descriptor frame"));
    }
    descriptors
        .pop()
        .ok_or_else(|| invalid("Missing descriptor"))
}

fn descriptor_message(iov: &mut libc::iovec, control: &mut [usize; CONTROL_WORDS]) -> libc::msghdr {
    // SAFETY: a zeroed msghdr has empty name and flags; recvmsg/sendmsg fill or ignore them.
    let mut message: libc::msghdr = unsafe { zeroed() };
    message.msg_iov = iov;
    message.msg_iovlen = 1;
    message.msg_control = control.as_mut_ptr().cast();
    message.msg_controllen = size_of_val(control);
    message
}

fn verify_peer(stream: &UnixStream, expected: PeerCredentials) -> io::Result<()> {
    if peer_credentials(stream)? == expected {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "Unexpected Unix socket peer",
        ))
    }
}

fn interrupted_retry(mut call: impl FnMut() -> isize) -> io::Result<isize> {
    loop {
        let result = call();
        if result >= 0 {
            return Ok(result);
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;
    use std::os::fd::AsFd;

    #[test]
    fn passes_one_close_on_exec_fd_only_to_the_expected_peer() {
        let (sender, receiver) = UnixStream::pair().unwrap();
        let peer = peer_credentials(&sender).unwrap();
        let file = File::open("/dev/null").unwrap();
        assert_eq!(
            send_fd(
                &sender,
                file.as_fd(),
                PeerCredentials {
                    pid: peer.pid + 1,
                    ..peer
                }
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );
        send_fd(&sender, file.as_fd(), peer).unwrap();
        let received = receive_fd(&receiver, peer).unwrap();
        // SAFETY: received owns a live descriptor extracted from SCM_RIGHTS.
        let flags = unsafe { libc::fcntl(received.as_raw_fd(), libc::F_GETFD) };
        assert_eq!(flags & libc::FD_CLOEXEC, libc::FD_CLOEXEC);
    }
}
