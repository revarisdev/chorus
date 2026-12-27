use std::os::fd::RawFd;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

/// Sets `flag` on SIGHUP, unless the server was started with that signal ignored, as `nohup` does.
pub fn register_hangup(flag: Arc<AtomicBool>) -> bool {
    let mut current: libc::sigaction = unsafe { std::mem::zeroed() };
    let ignored = unsafe { libc::sigaction(libc::SIGHUP, std::ptr::null(), &mut current) } == 0 && current.sa_sigaction == libc::SIG_IGN;
    ignored || signal_hook::flag::register(libc::SIGHUP, flag).is_ok()
}

/// Whether the terminal on stdin was closed. Reading its events would never return.
pub fn terminal_closed() -> bool {
    closed(libc::STDIN_FILENO)
}

fn closed(fd: RawFd) -> bool {
    let mut poll = libc::pollfd { fd, events: 0, revents: 0 };
    unsafe { libc::poll(&mut poll, 1, 0) > 0 && poll.revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0 }
}

pub fn read_available(buffer: &mut [u8]) -> Option<usize> {
    let mut poll = libc::pollfd {
        fd: libc::STDIN_FILENO,
        events: libc::POLLIN,
        revents: 0,
    };
    let ready = unsafe { libc::poll(&mut poll, 1, 0) };
    if ready <= 0 || poll.revents & (libc::POLLIN | libc::POLLHUP) == 0 {
        return if poll.revents & libc::POLLNVAL != 0 { None } else { Some(0) };
    }
    let read = unsafe { libc::read(libc::STDIN_FILENO, buffer.as_mut_ptr().cast(), buffer.len()) };
    if read <= 0 { None } else { Some(read as usize) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_terminal_is_closed_once_its_other_end_is_gone() {
        let (mut controller, mut terminal) = (0, 0);
        let null = std::ptr::null_mut();
        assert_eq!(unsafe { libc::openpty(&mut controller, &mut terminal, null, null.cast(), null.cast()) }, 0);
        assert!(!closed(terminal));
        unsafe { libc::close(controller) };
        assert!(closed(terminal));
        unsafe { libc::close(terminal) };
    }
}
