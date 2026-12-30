package quic

// urnetwork: the connection's run loop timers (resetTimer, connLoopTimers)
// against the Reset upstream re-armed one timer with. Under virtual time, a
// loop like the connection's sets a deadline that stays, moves earlier or
// later, or is already due, then waits for its timer or for an event that
// comes first, and handles a fire as the run loop does: a fire for a deadline
// it no longer waits for re-arms and waits on. The loop must wake for its
// deadlines at the same instants with either arming, keep a bounded set of
// timers, and Reset a timer that may be in the runtime's heap only when every
// timer it keeps is in use.

import (
	"math/rand"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/urnetwork/quic-go/v2026/internal/monotime"
)

// A loop's waits, as the time since the loop started of each wake for its
// deadline, and the wakes for nothing.
type connTimerTestWakes struct {
	deadlines []time.Duration
	stale     int
}

// Runs the loop with resetTimer, or with upstream's Reset when reset is set.
func connTimerTestLoop(t *testing.T, seed int64, reset bool) connTimerTestWakes {
	var wakes connTimerTestWakes
	synctest.Test(t, func(t *testing.T) {
		rng := rand.New(rand.NewSource(seed))
		start := monotime.Now()
		deadline := start.Add(time.Second)
		c := &Conn{}
		c.timers.start(deadline)
		upstream := time.NewTimer(monotime.Until(deadline))
		for range 1000 {
			switch rng.Intn(6) {
			case 0:
				// unchanged
			case 1:
				deadline = monotime.Now().Add(time.Duration(1+rng.Intn(50)) * time.Millisecond)
			case 2:
				deadline = deadline.Add(time.Duration(1+rng.Intn(20)) * time.Millisecond)
			case 3:
				deadline = deadline.Add(-time.Duration(1+rng.Intn(20)) * time.Millisecond)
			case 4:
				// already due
				deadline = monotime.Now().Add(-time.Millisecond)
			case 5:
				// a far deadline, as the idle or keep-alive timeout
				deadline = monotime.Now().Add(time.Duration(1+rng.Intn(10)) * time.Second)
			}
			// an event comes after a while, never at the deadline's instant
			eventIn := time.Duration(1+rng.Intn(60)) * time.Millisecond
			if monotime.Now().Add(eventIn) == deadline {
				eventIn += time.Nanosecond
			}
			event := time.NewTimer(eventIn)
			if reset {
				upstream.Reset(monotime.Until(deadline))
				select {
				case <-upstream.C:
					wakes.deadlines = append(wakes.deadlines, monotime.Since(start))
				case <-event.C:
				}
			} else {
				c.resetTimer(deadline)
			wait:
				for {
					select {
					case <-c.timers.C():
						if !c.timers.fired() {
							wakes.stale += 1
							c.resetTimer(deadline)
							continue
						}
						wakes.deadlines = append(wakes.deadlines, monotime.Since(start))
					case <-event.C:
					}
					break wait
				}
			}
			event.Stop()
		}
		upstream.Stop()
		c.timers.stop()
	})
	return wakes
}

func TestUrnetworkConnTimerFiresAsTheResetDid(t *testing.T) {
	stale := 0
	for seed := int64(1); seed <= 100; seed += 1 {
		wakes := connTimerTestLoop(t, seed, false)
		resetWakes := connTimerTestLoop(t, seed, true)
		if !slices.Equal(wakes.deadlines, resetWakes.deadlines) {
			t.Fatalf("seed %d: the loop woke for its deadline at %v, with the reset at %v", seed, wakes.deadlines, resetWakes.deadlines)
		}
		if len(wakes.deadlines) < 100 {
			t.Fatalf("seed %d: the loop woke for its deadline %d times: the test did not exercise it", seed, len(wakes.deadlines))
		}
		stale += wakes.stale
	}
	if stale == 0 {
		t.Fatal("no timer fired for a deadline that had moved later: the test did not exercise it")
	}
}

// The timers a set holds, armed.
func connTimerTestArmed(s *connLoopTimers) int {
	armed := 0
	for _, timer := range s.timers {
		if timer.timer != nil {
			armed += 1
		}
	}
	return armed
}

// A deadline at or after the active timer's keeps it; a timer that fired is
// re-armed; an earlier deadline parks the active timer and waits on another: a
// new one while the set has room, then a parked one whose time passed (out of
// the heap), else the latest one parked before the deadline, else the active
// one moved.
func TestUrnetworkConnTimerKeepsATimerAtOrBeforeTheDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var s connLoopTimers
		start := monotime.Now()
		s.start(start.Add(5 * time.Second))
		first := s.timers[s.active].timer

		// later deadlines keep the timer
		s.reset(start.Add(5 * time.Second))
		s.reset(start.Add(6 * time.Second))
		if s.timers[s.active].timer != first || connTimerTestArmed(&s) != 1 {
			t.Fatal("a later deadline did not keep the timer")
		}

		// earlier deadlines park it and wait on new timers, up to the set's
		// count: 300, 200 and 100 ms
		for i := 1; i < connLoopTimerCount; i += 1 {
			s.reset(start.Add(time.Duration(connLoopTimerCount-i) * 100 * time.Millisecond))
			if connTimerTestArmed(&s) != i+1 || s.timers[s.active].deadline != s.deadline {
				t.Fatalf("an earlier deadline armed %d timers, active for %v, want %d for %v",
					connTimerTestArmed(&s), s.timers[s.active].deadline-start, i+1, s.deadline-start)
			}
		}

		// one before them all, with every timer in use, moves the active one
		s.reset(start.Add(50 * time.Millisecond))
		if s.timers[s.active].deadline != s.deadline || connTimerTestArmed(&s) != connLoopTimerCount {
			t.Fatal("a deadline before every timer did not move the active one")
		}

		// the timer fires at its deadline and is re-armed
		<-s.C()
		if !s.fired() || monotime.Since(start) != 50*time.Millisecond {
			t.Fatalf("the fire for the deadline at %v was taken as stale", monotime.Since(start))
		}
		fired := s.active
		s.reset(monotime.Now().Add(20 * time.Second))
		if s.active != fired || s.timers[fired].deadline != s.deadline {
			t.Fatal("a timer that fired was not re-armed")
		}

		// a deadline of 250 ms waits on the one parked for 200 ms, which fires
		// stale, and is re-armed for it
		s.reset(start.Add(250 * time.Millisecond))
		if s.timers[s.active].deadline != start.Add(200*time.Millisecond) {
			t.Fatalf("a deadline of 250ms waits on a timer for %v", s.timers[s.active].deadline-start)
		}
		<-s.C()
		if s.fired() || monotime.Since(start) != 200*time.Millisecond {
			t.Fatal("a fire for a deadline that moved later was taken as the deadline's")
		}
		s.reset(start.Add(250 * time.Millisecond))
		<-s.C()
		if !s.fired() || monotime.Since(start) != 250*time.Millisecond {
			t.Fatalf("the re-armed timer fired at %v for the deadline at 250ms", monotime.Since(start))
		}
		s.reset(monotime.Now().Add(20 * time.Second))

		// once its time passed, the one parked for 300 ms is out of the heap and
		// is armed again
		time.Sleep(time.Second)
		s.reset(monotime.Now().Add(10 * time.Millisecond))
		if s.timers[s.active].deadline != s.deadline || connTimerTestArmed(&s) != connLoopTimerCount {
			t.Fatal("a parked timer whose time passed was not armed again")
		}
		for i, timer := range s.timers {
			if i != s.active && timer.deadline == start.Add(300*time.Millisecond) {
				t.Fatal("the timer parked for 300ms was not the one armed again")
			}
		}
		s.stop()
	})
}
