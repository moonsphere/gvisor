pub const SIZE_OF_PACKET_HEADER: usize = 16;
pub const SIZE_OF_BUFFER_DESCRIPTOR: usize = 12;
pub const SIZE_OF_CONSUMED_PACKET_HEADER: usize = 8;
pub const SIZE_OF_CONSUMED_BUFFER: usize = 28;
pub const SIZE_OF_POSTED_BUFFER: usize = 32;

const PACKET_ID: usize = 0;
const PACKET_SIZE: usize = 8;
const PACKET_RESERVED: usize = 12;

const BUFFER_OFFSET: usize = 0;
const BUFFER_SIZE: usize = 8;

const CONSUMED_PACKET_SIZE: usize = 0;
const CONSUMED_PACKET_RESERVED: usize = 4;

const CONSUMED_OFFSET: usize = 0;
const CONSUMED_SIZE: usize = 8;
const CONSUMED_USER_DATA: usize = 12;
const CONSUMED_ID: usize = 20;

const POSTED_OFFSET: usize = 0;
const POSTED_SIZE: usize = 8;
const POSTED_USER_DATA: usize = 16;
const POSTED_ID: usize = 24;

#[derive(Debug, Clone, Copy)]
pub struct TxPacketInfo {
    pub id: u64,
    pub size: u32,
    pub reserved: u32,
    pub buffer_count: usize,
}

#[derive(Debug, Clone, Copy)]
pub struct TxBufferDescriptor {
    pub offset: u64,
    pub size: u32,
}

#[derive(Debug, Clone, Copy)]
pub struct RxBufferDescriptor {
    pub offset: u64,
    pub size: u32,
    pub id: u64,
    pub user_data: u64,
}

pub fn decode_tx_packet_header(buf: &[u8]) -> TxPacketInfo {
    let id = u64::from_le_bytes(buf[PACKET_ID..PACKET_ID + 8].try_into().unwrap());
    let size = u32::from_le_bytes(buf[PACKET_SIZE..PACKET_SIZE + 4].try_into().unwrap());
    let reserved = u32::from_le_bytes(
        buf[PACKET_RESERVED..PACKET_RESERVED + 4]
            .try_into()
            .unwrap(),
    );
    let buffer_count = (buf.len() - SIZE_OF_PACKET_HEADER) / SIZE_OF_BUFFER_DESCRIPTOR;
    TxPacketInfo {
        id,
        size,
        reserved,
        buffer_count,
    }
}

pub fn decode_tx_buffer_header(buf: &[u8], index: usize) -> TxBufferDescriptor {
    let start = SIZE_OF_PACKET_HEADER + index * SIZE_OF_BUFFER_DESCRIPTOR;
    let offset = u64::from_le_bytes(
        buf[start + BUFFER_OFFSET..start + BUFFER_OFFSET + 8]
            .try_into()
            .unwrap(),
    );
    let size = u32::from_le_bytes(
        buf[start + BUFFER_SIZE..start + BUFFER_SIZE + 4]
            .try_into()
            .unwrap(),
    );
    TxBufferDescriptor { offset, size }
}

pub fn encode_tx_completion(buf: &mut [u8], id: u64) {
    buf[..8].copy_from_slice(&id.to_le_bytes());
}

pub fn decode_rx_buffer_header(buf: &[u8]) -> RxBufferDescriptor {
    let offset = u64::from_le_bytes(buf[POSTED_OFFSET..POSTED_OFFSET + 8].try_into().unwrap());
    let size = u32::from_le_bytes(buf[POSTED_SIZE..POSTED_SIZE + 4].try_into().unwrap());
    let user_data = u64::from_le_bytes(
        buf[POSTED_USER_DATA..POSTED_USER_DATA + 8]
            .try_into()
            .unwrap(),
    );
    let id = u64::from_le_bytes(buf[POSTED_ID..POSTED_ID + 8].try_into().unwrap());
    RxBufferDescriptor {
        offset,
        size,
        id,
        user_data,
    }
}

pub fn rx_completion_size(count: usize) -> usize {
    SIZE_OF_CONSUMED_PACKET_HEADER + count * SIZE_OF_CONSUMED_BUFFER
}

pub fn encode_rx_completion_header(buf: &mut [u8], size: u32, reserved: u32) {
    buf[CONSUMED_PACKET_SIZE..CONSUMED_PACKET_SIZE + 4].copy_from_slice(&size.to_le_bytes());
    buf[CONSUMED_PACKET_RESERVED..CONSUMED_PACKET_RESERVED + 4]
        .copy_from_slice(&reserved.to_le_bytes());
}

pub fn encode_rx_completion_buffer(buf: &mut [u8], index: usize, desc: RxBufferDescriptor) {
    let start = SIZE_OF_CONSUMED_PACKET_HEADER + index * SIZE_OF_CONSUMED_BUFFER;
    buf[start + CONSUMED_OFFSET..start + CONSUMED_OFFSET + 8]
        .copy_from_slice(&desc.offset.to_le_bytes());
    buf[start + CONSUMED_SIZE..start + CONSUMED_SIZE + 4].copy_from_slice(&desc.size.to_le_bytes());
    buf[start + CONSUMED_USER_DATA..start + CONSUMED_USER_DATA + 8]
        .copy_from_slice(&desc.user_data.to_le_bytes());
    buf[start + CONSUMED_ID..start + CONSUMED_ID + 8].copy_from_slice(&desc.id.to_le_bytes());
}

pub fn decode_rx_completion_header(buf: &[u8]) -> (u32, u32) {
    let size = u32::from_le_bytes(
        buf[CONSUMED_PACKET_SIZE..CONSUMED_PACKET_SIZE + 4]
            .try_into()
            .unwrap(),
    );
    let reserved = u32::from_le_bytes(
        buf[CONSUMED_PACKET_RESERVED..CONSUMED_PACKET_RESERVED + 4]
            .try_into()
            .unwrap(),
    );
    (size, reserved)
}

pub fn decode_rx_completion_buffer(buf: &[u8], index: usize) -> RxBufferDescriptor {
    let start = SIZE_OF_CONSUMED_PACKET_HEADER + index * SIZE_OF_CONSUMED_BUFFER;
    let offset = u64::from_le_bytes(
        buf[start + CONSUMED_OFFSET..start + CONSUMED_OFFSET + 8]
            .try_into()
            .unwrap(),
    );
    let size = u32::from_le_bytes(
        buf[start + CONSUMED_SIZE..start + CONSUMED_SIZE + 4]
            .try_into()
            .unwrap(),
    );
    let user_data = u64::from_le_bytes(
        buf[start + CONSUMED_USER_DATA..start + CONSUMED_USER_DATA + 8]
            .try_into()
            .unwrap(),
    );
    let id = u64::from_le_bytes(
        buf[start + CONSUMED_ID..start + CONSUMED_ID + 8]
            .try_into()
            .unwrap(),
    );
    RxBufferDescriptor {
        offset,
        size,
        id,
        user_data,
    }
}

pub fn posted_buffers_limit(pipe_capacity_bytes: usize) -> usize {
    pipe_capacity_bytes / SIZE_OF_POSTED_BUFFER
}
