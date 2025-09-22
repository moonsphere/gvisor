//go:build linux

package main

/*
#cgo linux LDFLAGS: -L${SRCDIR}/../../g2rtest/target/debug -lg2rtest -lpthread -ldl
int g2r_server_start(const int* req_fds, const int* resp_fds);
void g2r_server_stop();
*/
import "C"

import (
	"fmt"
	"log"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
	"gvisor.dev/gvisor/pkg/atomicbitops"
	"gvisor.dev/gvisor/pkg/eventfd"
	"gvisor.dev/gvisor/pkg/memutil"
	"gvisor.dev/gvisor/pkg/tcpip/link/sharedmem"
	"gvisor.dev/gvisor/pkg/tcpip/link/sharedmem/queue"
)

const bufferSize = sharedmem.DefaultBufferSize

type mappedQueue struct {
	data       []byte
	txPipe     []byte
	rxPipe     []byte
	sharedData []byte
	event      eventfd.Eventfd
	sharedPtr  *atomicbitops.Uint32
}

func mapFD(fd int) ([]byte, error) {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return nil, err
	}
	if st.Size > int64(math.MaxInt32) {
		return nil, fmt.Errorf("fd %d too large: %d", fd, st.Size)
	}
	addr, err := memutil.MapFile(0, uintptr(st.Size), unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED|unix.MAP_FILE, uintptr(fd), 0)
	if err != nil {
		return nil, fmt.Errorf("mmap fd %d: %w", fd, err)
	}
	var b []byte
	hdr := (*reflect.SliceHeader)(unsafe.Pointer(&b))
	hdr.Data = addr
	hdr.Len = int(st.Size)
	hdr.Cap = int(st.Size)
	return b, nil
}

func unmap(b []byte) {
	if len(b) == 0 {
		return
	}
	_ = unix.Munmap(b)
}

func sharedStatePtr(shared []byte) *atomicbitops.Uint32 {
	return (*atomicbitops.Uint32)(unsafe.Pointer(&shared[:4][0]))
}

func initRequestQueue(cfg sharedmem.QueueConfig) (*mappedQueue, *queue.Tx, error) {
	mq := &mappedQueue{}
	var err error
	if mq.txPipe, err = mapFD(cfg.TxPipeFD); err != nil {
		return nil, nil, fmt.Errorf("map tx pipe: %w", err)
	}
	if mq.rxPipe, err = mapFD(cfg.RxPipeFD); err != nil {
		return nil, nil, fmt.Errorf("map rx pipe: %w", err)
	}
	if mq.data, err = mapFD(cfg.DataFD); err != nil {
		return nil, nil, fmt.Errorf("map data: %w", err)
	}
	if mq.sharedData, err = mapFD(cfg.SharedDataFD); err != nil {
		return nil, nil, fmt.Errorf("map shared data: %w", err)
	}
	dupEvent, err := cfg.EventFD.Dup()
	if err != nil {
		return nil, nil, fmt.Errorf("dup eventfd: %w", err)
	}
	mq.event = dupEvent
	mq.sharedPtr = sharedStatePtr(mq.sharedData)

	tx := &queue.Tx{}
	tx.Init(mq.txPipe, mq.rxPipe, mq.sharedPtr)
	return mq, tx, nil
}

func initResponseQueue(cfg sharedmem.QueueConfig) (*mappedQueue, *queue.Rx, error) {
	mq := &mappedQueue{}
	var err error
	if mq.txPipe, err = mapFD(cfg.TxPipeFD); err != nil {
		return nil, nil, fmt.Errorf("map fill pipe: %w", err)
	}
	if mq.rxPipe, err = mapFD(cfg.RxPipeFD); err != nil {
		return nil, nil, fmt.Errorf("map completion pipe: %w", err)
	}
	if mq.data, err = mapFD(cfg.DataFD); err != nil {
		return nil, nil, fmt.Errorf("map data: %w", err)
	}
	if mq.sharedData, err = mapFD(cfg.SharedDataFD); err != nil {
		return nil, nil, fmt.Errorf("map shared data: %w", err)
	}
	dupEvent, err := cfg.EventFD.Dup()
	if err != nil {
		return nil, nil, fmt.Errorf("dup eventfd: %w", err)
	}
	mq.event = dupEvent
	mq.sharedPtr = sharedStatePtr(mq.sharedData)

	rx := &queue.Rx{}
	rx.Init(mq.txPipe, mq.rxPipe, mq.sharedPtr)
	return mq, rx, nil
}

func cleanupMappedQueue(mq *mappedQueue) {
	if mq == nil {
		return
	}
	unmap(mq.txPipe)
	unmap(mq.rxPipe)
	unmap(mq.data)
	unmap(mq.sharedData)
	_ = mq.event.Close()
}

func startRustServer(reqCfg, respCfg sharedmem.QueueConfig) error {
	req := [5]C.int{
		C.int(reqCfg.DataFD),
		C.int(reqCfg.EventFD.FD()),
		C.int(reqCfg.TxPipeFD),
		C.int(reqCfg.RxPipeFD),
		C.int(reqCfg.SharedDataFD),
	}
	resp := [5]C.int{
		C.int(respCfg.DataFD),
		C.int(respCfg.EventFD.FD()),
		C.int(respCfg.TxPipeFD),
		C.int(respCfg.RxPipeFD),
		C.int(respCfg.SharedDataFD),
	}
	rc := C.g2r_server_start(&req[0], &resp[0])
	if rc != 0 {
		return fmt.Errorf("g2r_server_start failed: %d", int(rc))
	}
	return nil
}

func sendRequest(tx *queue.Tx, mq *mappedQueue, offset *uint64, id uint64, payload []byte) error {
	if len(payload) > bufferSize {
		return fmt.Errorf("payload too large")
	}
	cur := *offset
	if cur+uint64(bufferSize) >= uint64(len(mq.data)) {
		cur = 0
	}
	copy(mq.data[cur:][:len(payload)], payload)
	buf := queue.TxBuffer{Offset: cur, Size: uint32(len(payload))}
	if !tx.Enqueue(id, uint32(len(payload)), 1, &buf) {
		return fmt.Errorf("enqueue failed")
	}
	if tx.NotificationsEnabled() {
		if err := mq.event.Notify(); err != nil {
			return err
		}
	}
	*offset = cur + uint64(bufferSize)
	return nil
}

func waitForResponse(rx *queue.Rx, mq *mappedQueue, scratch []queue.RxBuffer) (string, error) {
	for {
		bufs, total := rx.Dequeue(scratch[:0])
		if len(bufs) == 0 {
			rx.EnableNotification()
			bufs, total = rx.Dequeue(scratch[:0])
			if len(bufs) == 0 {
				if err := mq.event.Wait(); err != nil {
					return "", err
				}
				rx.DisableNotification()
				continue
			}
			rx.DisableNotification()
		}
		response := make([]byte, total)
		copied := 0
		for i := range bufs {
			copy(response[copied:], mq.data[bufs[i].Offset:][:bufs[i].Size])
			copied += int(bufs[i].Size)
			bufs[i].Size = bufferSize
		}
		if !rx.PostBuffers(bufs) {
			return "", fmt.Errorf("repost failed")
		}
		return string(response), nil
	}
}

func postResponseBuffers(rx *queue.Rx, mq *mappedQueue) error {
	count := len(mq.data) / bufferSize
	bufs := make([]queue.RxBuffer, 0, count)
	for i := 0; i < count; i++ {
		bufs = append(bufs, queue.RxBuffer{
			Offset: uint64(i) * uint64(bufferSize),
			Size:   bufferSize,
			ID:     uint64(i),
		})
	}
	if !rx.PostBuffers(bufs) {
		return fmt.Errorf("post buffers failed")
	}
	return nil
}

func main() {
	qp, err := sharedmem.NewQueuePair(sharedmem.QueueOptions{})
	if err != nil {
		log.Fatalf("queue pair: %v", err)
	}
	defer qp.Close()

	reqCfg := qp.TXQueueConfig()
	respCfg := qp.RXQueueConfig()

	reqMapped, tx, err := initRequestQueue(reqCfg)
	if err != nil {
		log.Fatalf("init request queue: %v", err)
	}
	defer cleanupMappedQueue(reqMapped)

	respMapped, rx, err := initResponseQueue(respCfg)
	if err != nil {
		log.Fatalf("init response queue: %v", err)
	}
	defer cleanupMappedQueue(respMapped)

	if err := postResponseBuffers(rx, respMapped); err != nil {
		log.Fatalf("post buffers: %v", err)
	}

	if err := startRustServer(reqCfg, respCfg); err != nil {
		log.Fatalf("start rust server: %v", err)
	}
	defer C.g2r_server_stop()

	var dataOffset uint64
	scratch := make([]queue.RxBuffer, 0, 8)
	for i := 0; i < 3; i++ {
		id := uint64(i + 1)
		payload := []byte(fmt.Sprintf("request-%d", id))
		if err := sendRequest(tx, reqMapped, &dataOffset, id, payload); err != nil {
			log.Fatalf("send request: %v", err)
		}
		resp, err := waitForResponse(rx, respMapped, scratch)
		if err != nil {
			log.Fatalf("wait response: %v", err)
		}
		parts := strings.SplitN(resp, "|", 2)
		if len(parts) != 2 {
			log.Fatalf("bad response: %q", resp)
		}
		gotID, err := strconv.ParseUint(parts[0], 10, 64)
		if err != nil || gotID != id {
			log.Fatalf("response id mismatch: %q (%v)", parts[0], err)
		}
		fmt.Printf("go received -> %s\n", parts[1])
	}

	time.Sleep(100 * time.Millisecond)
}
