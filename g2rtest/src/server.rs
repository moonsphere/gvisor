use std::os::unix::io::RawFd;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use nix::sys::eventfd::EventFd;
use nix::unistd::close;

use crate::pipe::{Rx, RxSlice, Tx};
use crate::queue::{
    decode_rx_buffer_header, decode_tx_buffer_header, decode_tx_packet_header,
    encode_rx_completion_buffer, encode_rx_completion_header, rx_completion_size,
    RxBufferDescriptor,
};
use crate::shm::{map_fd, MappedRegion};

#[derive(Debug, Clone)]
pub struct RawQueueConfig {
    pub data_fd: RawFd,
    pub event_fd: RawFd,
    pub tx_pipe_fd: RawFd,
    pub rx_pipe_fd: RawFd,
    pub shared_data_fd: RawFd,
}

fn atomic_from_region(region: &MappedRegion) -> Result<SharedState> {
    if region.len() < std::mem::size_of::<u32>() {
        anyhow::bail!("shared data region too small");
    }
    Ok(SharedState(region.as_ptr().cast()))
}

unsafe fn region_read(region: &MappedRegion, offset: usize, len: usize) -> &[u8] {
    std::slice::from_raw_parts(region.as_ptr().add(offset), len)
}

unsafe fn region_write(region: &MappedRegion, offset: usize, data: &[u8]) {
    std::ptr::copy_nonoverlapping(data.as_ptr(), region.as_ptr().add(offset), data.len());
}

#[derive(Clone, Copy)]
struct SharedState(*mut AtomicU32);

unsafe impl Send for SharedState {}
unsafe impl Sync for SharedState {}

impl SharedState {
    fn store(&self, value: u32) {
        unsafe { &*self.0 }.store(value, Ordering::SeqCst);
    }

    fn load(&self) -> u32 {
        unsafe { &*self.0 }.load(Ordering::SeqCst)
    }
}

struct RequestQueue {
    packet_pipe: Mutex<Rx>,
    completion_pipe: Mutex<Tx>,
    packet_pipe_region: Arc<MappedRegion>,
    completion_pipe_region: Arc<MappedRegion>,
    data: Arc<MappedRegion>,
    event_fd: EventFd,
    shared_region: Arc<MappedRegion>,
    shared_state: SharedState,
}

struct ResponseQueue {
    fill_pipe: Mutex<Rx>,
    completion_pipe: Mutex<Tx>,
    fill_pipe_region: Arc<MappedRegion>,
    completion_pipe_region: Arc<MappedRegion>,
    data: Arc<MappedRegion>,
    event_fd: EventFd,
    shared_region: Arc<MappedRegion>,
    shared_state: SharedState,
}

impl RequestQueue {
    fn new(cfg: RawQueueConfig) -> Result<Self> {
        let data_map = map_fd(cfg.data_fd).context("map data region");
        close(cfg.data_fd).ok();
        let data_region = Arc::new(data_map?);

        let packet_map = map_fd(cfg.tx_pipe_fd).context("map packet pipe");
        close(cfg.tx_pipe_fd).ok();
        let packet_region = Arc::new(packet_map?);

        let completion_map = map_fd(cfg.rx_pipe_fd).context("map completion pipe");
        close(cfg.rx_pipe_fd).ok();
        let completion_region = Arc::new(completion_map?);

        let shared_map = map_fd(cfg.shared_data_fd).context("map shared data");
        close(cfg.shared_data_fd).ok();
        let shared_region = Arc::new(shared_map?);

        let packet_pipe = Rx::new(&packet_region);
        let completion_pipe = Tx::new(&completion_region);
        let shared_state = atomic_from_region(&shared_region)?;

        Ok(Self {
            packet_pipe: Mutex::new(packet_pipe),
            completion_pipe: Mutex::new(completion_pipe),
            packet_pipe_region: packet_region,
            completion_pipe_region: completion_region,
            data: data_region,
            event_fd: unsafe { EventFd::from_raw_fd(cfg.event_fd) },
            shared_region,
            shared_state,
        })
    }

    fn enable_notification(&self) {
        self.shared_state.store(2);
    }

    fn disable_notification(&self) {
        self.shared_state.store(1);
    }

    fn wait_for_packets(&self) -> Result<()> {
        self.event_fd.read().context("eventfd read failed")?;
        Ok(())
    }

    fn receive(&self, stop: &AtomicBool) -> Result<Option<RequestMessage>> {
        let mut rx = self.packet_pipe.lock().unwrap();
        if let Some(slice) = rx.pull() {
            let msg = self.decode_message(slice)?;
            rx.flush();
            return Ok(Some(msg));
        }
        drop(rx);
        self.enable_notification();
        loop {
            if stop.load(Ordering::SeqCst) {
                self.disable_notification();
                return Ok(None);
            }
            let mut rx = self.packet_pipe.lock().unwrap();
            if let Some(slice) = rx.pull() {
                self.disable_notification();
                let msg = self.decode_message(slice)?;
                rx.flush();
                return Ok(Some(msg));
            }
            drop(rx);
            self.wait_for_packets()?;
        }
    }

    fn wake(&self) {
        let _ = self.event_fd.write(1);
    }

    fn decode_message(&self, slice: RxSlice) -> Result<RequestMessage> {
        let buf = unsafe { slice.as_slice() };
        let info = decode_tx_packet_header(buf);
        let mut data = Vec::with_capacity(info.size as usize);
        let mut remaining = info.size as usize;
        for i in 0..info.buffer_count {
            let desc = decode_tx_buffer_header(buf, i);
            let copy_len = remaining.min(desc.size as usize);
            let offset = desc.offset as usize;
            let source = unsafe { region_read(&self.data, offset, copy_len) };
            data.extend_from_slice(source);
            remaining -= copy_len;
            if remaining == 0 {
                break;
            }
        }
        let mut completion = self.completion_pipe.lock().unwrap();
        if let Some(mut res) = completion.push(8) {
            unsafe { res.as_mut_slice() }.copy_from_slice(&info.id.to_le_bytes());
            completion.flush();
        }
        Ok(RequestMessage {
            id: info.id,
            payload: data,
        })
    }
}

impl ResponseQueue {
    fn new(cfg: RawQueueConfig) -> Result<Self> {
        let data_map = map_fd(cfg.data_fd).context("map data region");
        close(cfg.data_fd).ok();
        let data_region = Arc::new(data_map?);

        let fill_map = map_fd(cfg.tx_pipe_fd).context("map fill pipe");
        close(cfg.tx_pipe_fd).ok();
        let fill_region = Arc::new(fill_map?);

        let completion_map = map_fd(cfg.rx_pipe_fd).context("map completion pipe");
        close(cfg.rx_pipe_fd).ok();
        let completion_region = Arc::new(completion_map?);

        let shared_map = map_fd(cfg.shared_data_fd).context("map shared data");
        close(cfg.shared_data_fd).ok();
        let shared_region = Arc::new(shared_map?);

        let fill_pipe = Rx::new(&fill_region);
        let completion_pipe = Tx::new(&completion_region);
        let shared_state = atomic_from_region(&shared_region)?;

        Ok(Self {
            fill_pipe: Mutex::new(fill_pipe),
            completion_pipe: Mutex::new(completion_pipe),
            fill_pipe_region: fill_region,
            completion_pipe_region: completion_region,
            data: data_region,
            event_fd: unsafe { EventFd::from_raw_fd(cfg.event_fd) },
            shared_region,
            shared_state,
        })
    }

    fn notifications_enabled(&self) -> bool {
        self.shared_state.load() != 1
    }

    fn notify(&self) -> Result<()> {
        if self.notifications_enabled() {
            self.event_fd.write(1).context("eventfd write failed")?;
        }
        Ok(())
    }

    fn transmit(&self, payload: &[u8]) -> Result<()> {
        let mut reader = payload;
        let mut buffers = Vec::new();
        let mut total_copied = 0u32;
        {
            let mut fill = self.fill_pipe.lock().unwrap();
            loop {
                if reader.is_empty() {
                    break;
                }
                if let Some(slice) = fill.pull() {
                    let desc = decode_rx_buffer_header(unsafe { slice.as_slice() });
                    let copy_len = reader.len().min(desc.size as usize);
                    unsafe {
                        region_write(&self.data, desc.offset as usize, &reader[..copy_len]);
                    }
                    reader = &reader[copy_len..];
                    total_copied += copy_len as u32;
                    buffers.push(RxBufferDescriptor {
                        offset: desc.offset,
                        size: copy_len as u32,
                        id: desc.id,
                        user_data: desc.user_data,
                    });
                    if reader.is_empty() {
                        break;
                    }
                } else {
                    fill.abort();
                    anyhow::bail!("not enough buffers to send response");
                }
            }
            fill.flush();
        }

        let mut completion = self.completion_pipe.lock().unwrap();
        let needed = rx_completion_size(buffers.len());
        if let Some(mut space) = completion.push(needed as u64) {
            let slice = unsafe { space.as_mut_slice() };
            encode_rx_completion_header(slice, total_copied, 0);
            for (i, desc) in buffers.iter().enumerate() {
                encode_rx_completion_buffer(slice, i, *desc);
            }
            completion.flush();
            drop(completion);
            self.notify()?;
            Ok(())
        } else {
            completion.abort();
            anyhow::bail!("failed to reserve completion space");
        }
    }
}

#[derive(Debug, Clone)]
pub struct RequestMessage {
    pub id: u64,
    pub payload: Vec<u8>,
}

pub struct SharedMemServer {
    requests: Arc<RequestQueue>,
    responses: Arc<ResponseQueue>,
}

impl SharedMemServer {
    pub fn new(request_cfg: RawQueueConfig, response_cfg: RawQueueConfig) -> Result<Self> {
        Ok(Self {
            requests: Arc::new(RequestQueue::new(request_cfg)?),
            responses: Arc::new(ResponseQueue::new(response_cfg)?),
        })
    }

    pub fn serve(&self, stop: &AtomicBool) -> Result<()> {
        while !stop.load(Ordering::SeqCst) {
            match self.requests.receive(stop)? {
                Some(msg) => {
                    if let Err(err) = self.handle_request(msg) {
                        eprintln!("request handling error: {err:?}");
                    }
                }
                None => break,
            }
        }
        Ok(())
    }

    fn handle_request(&self, msg: RequestMessage) -> Result<()> {
        let input = String::from_utf8(msg.payload).unwrap_or_else(|_| "<invalid utf8>".into());
        let response_text = format!("{}|rust handled: {input}", msg.id);
        self.responses.transmit(response_text.as_bytes())?;
        Ok(())
    }

    pub fn wake(&self) {
        self.requests.wake();
    }
}
