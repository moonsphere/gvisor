use std::slice;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use crate::server::{RawQueueConfig, SharedMemServer};

struct ServerHandle {
    server: Arc<SharedMemServer>,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

fn server_slot() -> &'static Mutex<Option<ServerHandle>> {
    static SLOT: OnceLock<Mutex<Option<ServerHandle>>> = OnceLock::new();
    SLOT.get_or_init(|| Mutex::new(None))
}

#[no_mangle]
pub extern "C" fn g2r_server_start(req_fds: *const i32, resp_fds: *const i32) -> i32 {
    if req_fds.is_null() || resp_fds.is_null() {
        return -1;
    }

    let req_slice = unsafe { slice::from_raw_parts(req_fds, 5) };
    let resp_slice = unsafe { slice::from_raw_parts(resp_fds, 5) };

    let req_cfg = RawQueueConfig {
        data_fd: req_slice[0],
        event_fd: req_slice[1],
        tx_pipe_fd: req_slice[2],
        rx_pipe_fd: req_slice[3],
        shared_data_fd: req_slice[4],
    };
    let resp_cfg = RawQueueConfig {
        data_fd: resp_slice[0],
        event_fd: resp_slice[1],
        tx_pipe_fd: resp_slice[2],
        rx_pipe_fd: resp_slice[3],
        shared_data_fd: resp_slice[4],
    };

    let server = match SharedMemServer::new(req_cfg, resp_cfg) {
        Ok(s) => Arc::new(s),
        Err(e) => {
            eprintln!("g2r_server_start: failed to initialize server: {e}");
            return -2;
        }
    };

    let slot = server_slot();
    let mut guard = slot.lock().unwrap();
    if guard.is_some() {
        eprintln!("g2r_server_start: server already running");
        return -3;
    }

    let stop = Arc::new(AtomicBool::new(false));
    let thread_server = Arc::clone(&server);
    let thread_stop = Arc::clone(&stop);

    let handle = std::thread::Builder::new()
        .name("g2r-server".into())
        .spawn(move || {
            if let Err(e) = thread_server.serve(&thread_stop) {
                eprintln!("g2r_server: serve loop exited with error: {e:?}");
            }
        });

    let thread = match handle {
        Ok(h) => Some(h),
        Err(e) => {
            eprintln!("g2r_server_start: failed to spawn thread: {e}");
            return -4;
        }
    };

    *guard = Some(ServerHandle {
        server,
        stop,
        thread,
    });
    0
}

#[no_mangle]
pub extern "C" fn g2r_server_stop() {
    let slot = server_slot();
    let mut guard = slot.lock().unwrap();
    if let Some(mut handle) = guard.take() {
        handle.stop.store(true, Ordering::SeqCst);
        handle.server.wake();
        if let Some(join) = handle.thread.take() {
            let _ = join.join();
        }
    }
}
