package utils

// urnetwork: the heap the allocator takes for an object, from a copy of the
// runtime's size classes (urnetwork_size_classes.go).

import (
	"slices"
	"testing"
	"unsafe"

	"github.com/urnetwork/quic-go/v2026/internal/protocol"
)

// keeps what AllocatedByteCount returns live, so a call is not dropped
var allocatedByteCountTestSink int64

// Learning the heap of an object allocates nothing, so the free lists'
// package variables take no init memory. It allocated an object of the size
// to read its capacity: 25,344 bytes of quic-go's inits in the ios network
// extension (TestUrnetworkInitAllocationBudget).
func TestUrnetworkAllocatedByteCountAllocatesNothing(t *testing.T) {
	byteCounts := []int{
		1,
		24,
		512,
		protocol.MaxPacketBufferSize,
		protocol.MaxLargePacketBufferSize,
		32 * 1024,
		40 * 1024,
		4 * 1024 * 1024,
	}
	for _, byteCount := range byteCounts {
		allocationCount := testing.AllocsPerRun(100, func() {
			allocatedByteCountTestSink = AllocatedByteCount(byteCount)
		})
		if allocationCount != 0 {
			t.Errorf("learning the heap of %d bytes made %v allocations, not none", byteCount, allocationCount)
		}
	}
}

// The heap AllocatedByteCount gives is what the runtime allocates: the
// capacity a nil slice grows to is the size class, or the whole pages, the
// allocator took for it. Every size through 64 KiB, which takes each size
// class through the largest (32 KiB) and each of their boundaries, then
// page boundaries through 4 MiB, with the sizes the free lists count that
// this package can name; the free lists' other items are structs well under
// 64 KiB. A toolchain whose size classes or rounding differ from the copy
// fails here.
func TestUrnetworkAllocatedByteCountIsTheRuntimes(t *testing.T) {
	mismatchCount := 0
	check := func(byteCount int) {
		allocated := AllocatedByteCount(byteCount)
		runtimeAllocated := int64(cap(slices.Grow([]byte(nil), byteCount)))
		if allocated != runtimeAllocated {
			mismatchCount += 1
			// the first few, for a table that differs everywhere
			if mismatchCount <= 16 {
				t.Errorf("the heap of %d bytes is %d, the runtime allocated %d", byteCount, allocated, runtimeAllocated)
			}
		}
	}
	checkCount := 0
	for byteCount := 0; byteCount <= 64*1024; byteCount += 1 {
		check(byteCount)
		checkCount += 1
	}
	// past it, each page boundary through 1 MiB and each 64 KiB one through
	// 4 MiB
	for pageEnd := 64 * 1024; pageEnd <= 4*1024*1024; pageEnd += 8 * 1024 {
		if 1024*1024 < pageEnd && pageEnd%(64*1024) != 0 {
			continue
		}
		check(pageEnd - 1)
		check(pageEnd)
		check(pageEnd + 1)
		checkCount += 3
	}
	for _, byteCount := range []int{
		protocol.MaxPacketBufferSize,
		protocol.MaxLargePacketBufferSize,
		// a func value with its receiver (wire.PutBackFunc)
		int(2 * unsafe.Sizeof(uintptr(0))),
	} {
		check(byteCount)
		checkCount += 1
	}
	if 0 < mismatchCount {
		t.Errorf("%d of %d sizes differ from the runtime's", mismatchCount, checkCount)
	}

	// a negative size panics, as the runtime's slices.Grow does
	panics := func(f func()) (panicked bool) {
		defer func() {
			panicked = recover() != nil
		}()
		f()
		return false
	}
	if !panics(func() { _ = slices.Grow([]byte(nil), -1) }) {
		t.Errorf("slices.Grow took a negative size")
	}
	if !panics(func() { allocatedByteCountTestSink = AllocatedByteCount(-1) }) {
		t.Errorf("a negative size has a heap")
	}
}
