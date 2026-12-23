package quic

import (
	"time"

	"github.com/urnetwork/quic-go/v2026/internal/monotime"
)

// urnetwork: the timers of a connection's run loop (URNETWORK.md, "The run
// loop timer").
//
// The run loop computes its deadline on each iteration (maybeResetTimer) and
// waits on a timer for it. A Reset of a channel timer that is still in the
// runtime's timer heap, which a timer the loop waited on is until it fires or
// its time passes, makes its P scan every timer in its heap once the new time
// comes (runtime.(*timers).adjust), and the loop's deadlines are often a few
// milliseconds out. Arming a new timer for each new deadline instead allocated
// one each time, several for each message a connection sends and receives.
//
// So the loop keeps a few timers and waits on one of them, the active timer,
// which is never armed later than the loop's deadline:
//   - a deadline at or after the active timer's is kept: the timer fires at
//     the deadline, or before it, for a deadline the loop no longer waits for;
//     that fire wakes the loop for nothing (fired reports it) and the loop
//     re-arms the timer, which a fire took out of the heap, for its deadline;
//   - a timer that fired is re-armed, an insert;
//   - an earlier deadline parks the active timer as it is and waits on another:
//     a parked timer armed for that deadline, else one out of the heap (never
//     armed since it fired, or its time passed, so the runtime removed it),
//     else the parked one armed latest before the deadline, else a new one, up
//     to connLoopTimerCount, else the active timer is Reset for it, the one
//     case that may set off a scan.
//
// So the loop wakes at each deadline it waits for, as it did, and its work on
// a wake is the same; a timer never fires after the loop's deadline. The loop
// may wake earlier for nothing, at most once for each time a timer was armed.
// The run loop's goroutine alone uses them.
type connLoopTimers struct {
	timers [connLoopTimerCount]connLoopTimer
	// the one the loop waits on
	active int
	// the deadline the loop waits for, the last reset
	deadline monotime.Time
}

// The timers a run loop keeps at most: one for each deadline the loop can
// move earlier to before the last one comes (the idle or keep-alive timeout,
// the loss detection timeout, the ack alarm and the pacing deadline).
const connLoopTimerCount = 4

// How long after a parked timer's time the runtime has surely taken it out of
// its heap, so a Reset is an insert: a P removes a timer whose time passed at
// its next timer check. A timer still in a heap is Reset all the same.
const connLoopTimerHeapLeave = time.Millisecond

type connLoopTimer struct {
	timer *time.Timer
	// what timer is armed for
	deadline monotime.Time
	// armed, and its value not received
	pending bool
}

// Arms the first timer for deadline, as the run loop starts.
func (s *connLoopTimers) start(deadline monotime.Time) {
	s.timers[0] = connLoopTimer{
		timer:    time.NewTimer(monotime.Until(deadline)),
		deadline: deadline,
		pending:  true,
	}
	s.active = 0
	s.deadline = deadline
}

// The channel of the active timer, which the run loop waits on.
func (s *connLoopTimers) C() <-chan time.Time {
	return s.timers[s.active].timer.C
}

// Takes the fire the run loop received from C, and reports whether it is for
// the loop's deadline. A fire for an earlier deadline, one the loop no longer
// waits for, reports false: the loop re-arms the timer and waits on.
func (s *connLoopTimers) fired() bool {
	t := &s.timers[s.active]
	t.pending = false
	return !t.deadline.Before(s.deadline)
}

// Sets the deadline the run loop waits for.
func (s *connLoopTimers) reset(deadline monotime.Time) {
	s.deadline = deadline
	active := &s.timers[s.active]
	if !active.pending {
		// it fired, so it is out of the heap
		active.arm(deadline)
		return
	}
	if !deadline.Before(active.deadline) {
		return
	}
	now := monotime.Now()
	exact, free, early, unused := -1, -1, -1, -1
	for i := range s.timers {
		t := &s.timers[i]
		switch {
		case i == s.active:
		case t.timer == nil:
			if unused < 0 {
				unused = i
			}
		case !t.pending || now.After(t.deadline.Add(connLoopTimerHeapLeave)):
			if free < 0 {
				free = i
			}
		case t.deadline == deadline:
			exact = i
		case t.deadline.Before(deadline):
			if early < 0 || s.timers[early].deadline.Before(t.deadline) {
				early = i
			}
		}
	}
	switch {
	case 0 <= exact:
		s.active = exact
	case 0 <= free:
		s.timers[free].arm(deadline)
		s.active = free
	case 0 <= early:
		s.active = early
	case 0 <= unused:
		s.timers[unused] = connLoopTimer{
			timer:    time.NewTimer(monotime.Until(deadline)),
			deadline: deadline,
			pending:  true,
		}
		s.active = unused
	default:
		active.arm(deadline)
	}
}

// Stops every timer, as the run loop ends.
func (s *connLoopTimers) stop() {
	for i := range s.timers {
		if t := s.timers[i].timer; t != nil {
			t.Stop()
		}
	}
}

// Arms the timer for deadline. A Reset of a pending timer, which may still be
// in a heap, is counted for the timer census (URNETWORK.md); one of a timer
// that fired is an insert.
func (t *connLoopTimer) arm(deadline monotime.Time) {
	d := monotime.Until(deadline)
	if t.pending {
		TimerCensusReset(TimerCensusSiteConnTimer, d)
	}
	t.timer.Reset(d)
	t.deadline = deadline
	t.pending = true
}
