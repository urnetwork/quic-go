package quic

// urnetwork: what quic-go's package inits allocate in the ios network
// extension, which the sdk holds to a budget with the other urnetwork
// packages' (its build/init_allocation_budget_test.go).

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

// What the quic-go packages the ios network extension links may allocate in
// their package inits, in bytes, as GODEBUG=inittrace=1 reports them. The
// extension is killed at about 50 MiB of phys_footprint, and init memory is
// spent before it does anything, so the sdk's
// TestIosExtensionInitAllocationBudget holds the urnetwork packages' inits to
// a budget; these hold quic-go's own, so an init here that grows fails here
// first. Each budget is the next multiple of 64 bytes above the value
// measured when it was set (go1.27.5, linux/amd64, 1000 runs, the same in
// every run). An init's bytes are the same from run to run up to its maps'
// growth, so a budget exceeded is an init that grew: make the new value lazy
// or allocation free rather than raise the budget, or raise it on purpose
// with the measurement in the commit. A package held to nothing may have no
// line: the trace leaves out a package with nothing to initialize.
var urnetworkInitByteBudgets = map[string]int64{
	// 3,984 bytes; 27,600 while the free lists learned the heap of their
	// items by allocating one of each size (utils.AllocatedByteCount)
	"github.com/urnetwork/quic-go/v2026": 4032,
	// 3,472 bytes; 5,120 before
	"github.com/urnetwork/quic-go/v2026/internal/wire": 3520,
	// 2,592 bytes; 2,672 before
	"github.com/urnetwork/quic-go/v2026/internal/ackhandler": 2624,
	// 2,560 bytes
	"github.com/urnetwork/quic-go/v2026/internal/handshake": 2624,
	// nothing, so no line; 1,864 bytes while it read the build info at init,
	// which lists more modules in the extension: 13,848 bytes there
	"github.com/urnetwork/quic-go/v2026/qlogwriter": 0,
}

// The budget of all the quic-go packages' inits together, the ones above
// included: 12,800 to 12,848 bytes when it was set, internal/protocol's 144
// to 192 as its first crypto/rand read goes; 14,664 to 14,712 while qlogwriter
// read the build info, 40,008 while the free lists learned their items' heap
// by allocating.
const urnetworkQuicInitByteBudget = 13 * 1024

// One line of the runtime's init trace.
var urnetworkInitTraceLinePattern = regexp.MustCompile(`^init (\S+) @\S+ ms, \S+ ms clock, (\d+) bytes, (\d+) allocs$`)

// The inits of the quic-go packages the ios network extension links stay
// within their budgets. This builds them as the sdk builds the extension's
// packages for its budget (testdata/initbudget), with the same flags and
// environment, and no tags: quic-go has no files under the sdk's. It runs the
// program with GODEBUG=inittrace=1 and reads the bytes each package's init
// allocated. Linux only, as the sdk's: the budgets are of a linux build.
func TestUrnetworkInitAllocationBudget(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the init budgets are measured on a linux build")
	}
	program := filepath.Join(t.TempDir(), "initbudget")
	build := exec.CommandContext(
		t.Context(),
		"go", "build",
		"-trimpath",
		"-o", program,
		"./testdata/initbudget",
	)
	build.Env = append(os.Environ(),
		"CGO_ENABLED=1", "GOEXPERIMENT=greenteagc", "GOFIPS140=off", "GOWORK=off",
	)
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build the quic-go packages: %v\n%s", err, output)
	}

	run := exec.CommandContext(t.Context(), program)
	run.Env = append(os.Environ(), "GODEBUG=inittrace=1")
	var trace strings.Builder
	run.Stderr = &trace
	if err := run.Run(); err != nil {
		t.Fatalf("run the quic-go packages: %v\n%s", err, trace.String())
	}

	initByteCounts := map[string]int64{}
	var quicInitByteCount int64
	for _, line := range strings.Split(trace.String(), "\n") {
		match := urnetworkInitTraceLinePattern.FindStringSubmatch(line)
		if match == nil {
			continue
		}
		byteCount, err := strconv.ParseInt(match[2], 10, 64)
		if err != nil {
			t.Fatalf("read the init trace line %q: %v", line, err)
		}
		initByteCounts[match[1]] += byteCount
		if match[1] == "github.com/urnetwork/quic-go/v2026" || strings.HasPrefix(match[1], "github.com/urnetwork/quic-go/") {
			quicInitByteCount += byteCount
		}
	}
	for packagePath, budget := range urnetworkInitByteBudgets {
		byteCount, ok := initByteCounts[packagePath]
		if !ok && budget != 0 {
			t.Errorf("the init trace has no line for %s:\n%s", packagePath, trace.String())
			continue
		}
		t.Logf("%s init allocated %d bytes (budget %d)", packagePath, byteCount, budget)
		if budget < byteCount {
			t.Errorf("%s init allocated %d bytes, over its budget of %d", packagePath, byteCount, budget)
		}
	}
	t.Logf("the quic-go inits allocated %d bytes (budget %d)", quicInitByteCount, urnetworkQuicInitByteBudget)
	if urnetworkQuicInitByteBudget < quicInitByteCount {
		t.Errorf(
			"the quic-go inits allocated %d bytes, over their budget of %d",
			quicInitByteCount, urnetworkQuicInitByteBudget,
		)
	}
}
