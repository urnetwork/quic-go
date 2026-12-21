package utils

import "slices"

// urnetwork: the heap the allocator takes for an object, from a copy of the
// runtime's size classes, so that learning it allocates nothing. The free
// lists' item sizes are package variables (FreeList.Register), set as a
// process starts, and the ios network extension spends its init memory before
// it does anything. Learning each size by allocating an object of it took
// 25,344 bytes of quic-go's inits, 20 KiB of it for the large packet buffer
// (URNETWORK.md, "A message's scratch").
//
// The copy is of go1.27.5, the same in go1.26.5 through go1.27.5: the object
// sizes of internal/runtime/gc's SizeClassToSize, and how runtime.roundupsize
// sizes an object without pointers. An object of up to the largest small size
// less the malloc header, 32,760 bytes, takes the smallest class that holds
// it; a larger one takes whole runtime pages, 8 KiB on every platform.
// GOEXPERIMENT=greenteagc changes how many objects a span holds, not the size
// an object takes.
// TestUrnetworkAllocatedByteCountIsTheRuntimes compares it with what the
// runtime allocates, for every size through 64 KiB and at page boundaries
// through 4 MiB, so a toolchain whose size classes or rounding differ fails
// the unit tests.

// The object sizes of the allocator's size classes, in bytes, smallest first.
var allocationSizeClassByteCounts = [...]uint16{
	8, 16, 24, 32, 48, 64, 80, 96,
	112, 128, 144, 160, 176, 192, 208, 224,
	240, 256, 288, 320, 352, 384, 416, 448,
	480, 512, 576, 640, 704, 768, 896, 1024,
	1152, 1280, 1408, 1536, 1792, 2048, 2304, 2688,
	3072, 3200, 3456, 4096, 4864, 5376, 6144, 6528,
	6784, 6912, 8192, 9472, 9728, 10240, 10880, 12288,
	13568, 14336, 16384, 18432, 19072, 20480, 21760, 24576,
	27264, 28672, 32768,
}

const (
	// the largest object the allocator gives a size class, in bytes: the
	// runtime's maxSmallSize less its malloc header (gc.MallocHeaderSize)
	largestSizeClassObjectByteCount = 32*1024 - 8
	// the runtime's page, in bytes (gc.PageSize), on every platform
	allocationPageByteCount = 8 * 1024
)

// Returns the heap the allocator takes for an object of byteCount bytes
// without pointers: its size class or, past the largest, its whole pages. An
// object with pointers takes the same while it has no malloc header, up to
// 512 bytes on a 64-bit platform. Allocates nothing, so a package variable may
// take it at init. Panics for a negative byteCount, as slices.Grow does.
func AllocatedByteCount(byteCount int) int64 {
	switch {
	case byteCount < 0:
		panic("cannot be negative")
	case byteCount == 0:
		return 0
	case byteCount <= largestSizeClassObjectByteCount:
		// the smallest class that holds it
		i, _ := slices.BinarySearch(allocationSizeClassByteCounts[:], uint16(byteCount))
		return int64(allocationSizeClassByteCounts[i])
	}
	pagedByteCount := byteCount + (allocationPageByteCount - 1)
	if pagedByteCount < byteCount {
		// too large to round up to a page: the runtime takes it as it is
		return int64(byteCount)
	}
	return int64(pagedByteCount &^ (allocationPageByteCount - 1))
}
