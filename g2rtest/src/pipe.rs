use std::marker::PhantomData;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::shm::MappedRegion;

const JUMP: u64 = u32::MAX as u64 + 1;
const OFFSET_MASK: u64 = u32::MAX as u64;
const REVOLUTION_MASK: u64 = !OFFSET_MASK;

const SIZE_OF_SLOT_HEADER: u64 = 8;
const SLOT_FREE: u64 = 1 << 63;
const SLOT_SIZE_MASK: u64 = u32::MAX as u64;

fn payload_to_slot_size(payload: u64) -> u64 {
    let s = SIZE_OF_SLOT_HEADER + payload;
    (s + SIZE_OF_SLOT_HEADER - 1) & !(SIZE_OF_SLOT_HEADER - 1)
}

fn slot_to_payload_size(offset: u64) -> u64 {
    offset - SIZE_OF_SLOT_HEADER
}

pub struct Pipe {
    ptr: *mut u8,
    len: usize,
}

unsafe impl Send for Pipe {}
unsafe impl Sync for Pipe {}

impl Pipe {
    pub fn new(region: &MappedRegion) -> Pipe {
        let aligned_len = region.len() & !((SIZE_OF_SLOT_HEADER as usize) - 1);
        Pipe {
            ptr: region.as_ptr(),
            len: aligned_len,
        }
    }

    fn data_ptr(&self, idx: u64) -> *mut u8 {
        unsafe {
            self.ptr
                .add(((idx & OFFSET_MASK) + SIZE_OF_SLOT_HEADER) as usize)
        }
    }

    fn read_atomic(&self, idx: u64) -> u64 {
        let ptr = unsafe { self.ptr.add((idx & OFFSET_MASK) as usize) } as *const AtomicU64;
        unsafe { &*ptr }.load(Ordering::SeqCst)
    }

    fn write(&self, idx: u64, v: u64) {
        let ptr = unsafe { self.ptr.add((idx & OFFSET_MASK) as usize) } as *mut u64;
        unsafe {
            ptr.write(v);
        }
    }

    fn write_atomic(&self, idx: u64, v: u64) {
        let ptr = unsafe { self.ptr.add((idx & OFFSET_MASK) as usize) } as *const AtomicU64;
        unsafe { &*(ptr as *mut AtomicU64) }.store(v, Ordering::SeqCst)
    }

    fn capacity(&self, record_size: u64) -> u64 {
        let available = (self.len as u64) - SIZE_OF_SLOT_HEADER;
        let entry = payload_to_slot_size(record_size);
        available / entry
    }
}

pub struct Tx {
    pipe: Pipe,
    max_payload_size: u64,
    head: u64,
    tail: u64,
    next: u64,
    tail_header: u64,
}

unsafe impl Send for Tx {}

pub struct TxReservation<'a> {
    ptr: *mut u8,
    len: usize,
    _marker: PhantomData<&'a mut [u8]>,
}

impl<'a> TxReservation<'a> {
    pub unsafe fn as_mut_slice(&mut self) -> &mut [u8] {
        std::slice::from_raw_parts_mut(self.ptr, self.len)
    }

    pub fn len(&self) -> usize {
        self.len
    }
}

impl Tx {
    pub fn new(region: &MappedRegion) -> Tx {
        let pipe = Pipe::new(region);
        let max_payload = (pipe.len as u64) - 2 * SIZE_OF_SLOT_HEADER;
        let tail = 0xffff_fffe_u64 * JUMP;
        let next = tail;
        let head = tail + JUMP;
        pipe.write(tail, SLOT_FREE);
        Tx {
            pipe,
            max_payload_size: max_payload,
            head,
            tail,
            next,
            tail_header: 0,
        }
    }

    pub fn capacity(&self, record_size: u64) -> u64 {
        self.pipe.capacity(record_size)
    }

    pub fn push<'a>(&'a mut self, payload: u64) -> Option<TxReservation<'a>> {
        if payload > self.max_payload_size {
            return None;
        }

        let message_ahead = self.next != self.tail;
        let total_len = payload_to_slot_size(payload);
        let mut new_next = self.next + total_len;
        let next_wrap = (self.next & REVOLUTION_MASK) | (self.pipe.len as u64);
        if (new_next as i64 - next_wrap as i64) >= 0 {
            new_next = (new_next & REVOLUTION_MASK) + JUMP;
            if !self.reclaim(new_next) {
                return None;
            }
            let wrapping_payload = slot_to_payload_size(new_next - self.next);
            let old_next = self.next;
            self.next = new_next;
            if message_ahead {
                self.pipe.write(old_next, wrapping_payload);
            } else {
                self.tail_header = wrapping_payload;
                self.flush();
            }
            return self.push(payload);
        }

        if !self.reclaim(new_next) {
            return None;
        }

        if message_ahead {
            self.pipe.write(self.next, payload);
        } else {
            self.tail_header = payload;
        }

        let data_ptr = self.pipe.data_ptr(self.next);
        self.next = new_next;
        Some(TxReservation {
            ptr: data_ptr,
            len: payload as usize,
            _marker: PhantomData,
        })
    }

    fn reclaim(&mut self, new_next: u64) -> bool {
        let mut head = self.head;
        while (new_next as i64 - head as i64) > 0 {
            let header = self.pipe.read_atomic(head);
            if header & SLOT_FREE == 0 {
                return false;
            }
            let payload_size = header & SLOT_SIZE_MASK;
            let new_head = head + payload_to_slot_size(payload_size);
            if (new_head as i64 - self.tail as i64) > JUMP as i64
                || (new_head & OFFSET_MASK) >= self.pipe.len as u64
            {
                return false;
            }
            head = new_head;
        }
        self.head = head;
        true
    }

    pub fn abort(&mut self) {
        self.next = self.tail;
    }

    pub fn flush(&mut self) {
        if self.next == self.tail {
            return;
        }
        if self.next != self.head {
            self.pipe.write(self.next, SLOT_FREE);
        }
        self.pipe.write_atomic(self.tail, self.tail_header);
        self.tail = self.next;
    }

    pub fn bytes(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.pipe.ptr, self.pipe.len) }
    }
}

pub struct Rx {
    pipe: Pipe,
    tail: u64,
    head: u64,
}

unsafe impl Send for Rx {}

pub struct RxSlice<'a> {
    ptr: *mut u8,
    len: usize,
    _marker: PhantomData<&'a [u8]>,
}

impl<'a> RxSlice<'a> {
    pub unsafe fn as_slice(&self) -> &[u8] {
        std::slice::from_raw_parts(self.ptr, self.len)
    }

    pub fn len(&self) -> usize {
        self.len
    }
}

impl Rx {
    pub fn new(region: &MappedRegion) -> Rx {
        let pipe = Pipe::new(region);
        let tail = 0xffff_fffe_u64 * JUMP;
        Rx {
            pipe,
            tail,
            head: tail,
        }
    }

    pub fn pull<'a>(&'a mut self) -> Option<RxSlice<'a>> {
        if self.head == self.tail + JUMP {
            return None;
        }
        let header = self.pipe.read_atomic(self.head);
        if header & SLOT_FREE != 0 {
            return None;
        }
        let payload_size = header & SLOT_SIZE_MASK;
        let new_head = self.head + payload_to_slot_size(payload_size);
        let head_wrap = (self.head & REVOLUTION_MASK) | (self.pipe.len as u64);
        if (new_head as i64 - head_wrap as i64) >= 0 {
            if (new_head as i64 - (self.tail + JUMP) as i64) > 0 {
                return None;
            }
            if new_head & OFFSET_MASK != 0 {
                return None;
            }
            if self.tail == self.head {
                self.pipe.write_atomic(
                    self.head,
                    SLOT_FREE | slot_to_payload_size(new_head - self.head),
                );
                self.tail = new_head;
            }
            self.head = new_head;
            return self.pull();
        }
        let data_ptr = self.pipe.data_ptr(self.head);
        self.head = new_head;
        Some(RxSlice {
            ptr: data_ptr,
            len: payload_size as usize,
            _marker: PhantomData,
        })
    }

    pub fn flush(&mut self) {
        if self.head == self.tail {
            return;
        }
        self.pipe.write_atomic(
            self.tail,
            SLOT_FREE | slot_to_payload_size(self.head - self.tail),
        );
        self.tail = self.head;
    }

    pub fn abort(&mut self) {
        self.head = self.tail;
    }

    pub fn bytes(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.pipe.ptr, self.pipe.len) }
    }
}
