package waypoint

// replay.go is the heart of the engine: it runs workflow code against a
// saved history.
//
// Every time a workflow needs to move forward, the worker runs the workflow
// function again from the top. Each step the code asks for (an activity, a
// sleep) is matched with the history in order:
//
//   - If the history already has that step's result, the call returns it at
//     once, without doing the work again.
//   - If the history has the step but no result yet, the workflow is waiting:
//     its goroutine is stopped with runtime.Goexit.
//   - If the step is not in the history yet, it is new: we record a new event
//     (ActivityScheduled / TimerStarted), and the goroutine stops when the code
//     waits for it.
//
// Because the same code with the same history always asks for the same steps,
// replaying rebuilds exactly where the run was, even on another machine.
// That is why workflow code must be deterministic: no time.Now, no random
// numbers, no direct I/O. Use activities for those, and ctx.Now for the time.

import (
	"encoding/json"
	"fmt"
	"reflect"
	"runtime"
	"runtime/debug"
	"time"
)

// Context is what workflow code gets instead of context.Context.
type Context interface {
	// ExecuteActivity schedules an activity (a normal function that may do I/O)
	// and returns a Future for its result. Several activities can be started
	// before waiting on any of them, and then they run in parallel.
	ExecuteActivity(activity any, args ...any) Future
	// Sleep waits durably: the timer is stored in the database, so it fires
	// even if every worker restarts in between.
	Sleep(d time.Duration)
	// Now is the deterministic workflow time: the time of the latest history
	// event the code has consumed. Use it instead of time.Now.
	Now() time.Time
	// WorkflowID is this run's ID.
	WorkflowID() string
}

// Future is the pending result of an activity.
type Future interface {
	// Get waits for the result and stores it in valuePtr (which may be nil).
	// It returns an *ActivityError if the activity failed for good.
	Get(valuePtr any) error
}

// newEvent is an event decided by this replay that is not saved yet.
type newEvent struct {
	Type     string
	Payload  []byte
	activity *activityScheduledPayload // set for ActivityScheduled
	timerMs  int64                     // set for TimerStarted
}

type nonDeterminismPanic struct{ msg string }

// workflowState implements Context for one replay.
type workflowState struct {
	workflowID string
	commands   []Event       // ActivityScheduled / TimerStarted events from history, in order
	results    map[int]Event // result events, keyed by the seq of the command they answer
	cmdIndex   int           // next command in history to match
	nextSeq    int           // seq the next new event will get
	newEvents  []newEvent
	now        time.Time
	optionsFor func(name string) ActivityOptions
}

func (s *workflowState) WorkflowID() string { return s.workflowID }
func (s *workflowState) Now() time.Time     { return s.now }

func (s *workflowState) advance(t time.Time) {
	if t.After(s.now) {
		s.now = t
	}
}

// command matches the step the code asks for with the next step in history,
// or records it as new. It returns the step's event seq.
func (s *workflowState) command(ev newEvent, name string) int {
	if s.cmdIndex < len(s.commands) {
		old := s.commands[s.cmdIndex]
		s.cmdIndex++
		if old.Type != ev.Type {
			panic(nonDeterminismPanic{fmt.Sprintf("event %d: history has %s, code asked for %s", old.Seq, old.Type, ev.Type)})
		}
		if ev.Type == EventActivityScheduled {
			var p activityScheduledPayload
			_ = json.Unmarshal(old.Payload, &p)
			if p.Name != name {
				panic(nonDeterminismPanic{fmt.Sprintf("event %d: history has activity %s, code asked for %s", old.Seq, p.Name, name)})
			}
		}
		return old.Seq
	}
	seq := s.nextSeq
	s.nextSeq++
	s.newEvents = append(s.newEvents, ev)
	return seq
}

func (s *workflowState) ExecuteActivity(activity any, args ...any) Future {
	name := nameOf(activity)
	argsJSON, err := encodeArgs(args)
	if err != nil {
		panic(fmt.Errorf("encode arguments for %s: %w", name, err))
	}
	p := &activityScheduledPayload{Name: name, Args: argsJSON, Options: s.optionsFor(name)}
	seq := s.command(newEvent{Type: EventActivityScheduled, Payload: mustJSON(p), activity: p}, name)
	return &future{s: s, seq: seq, activity: name}
}

func (s *workflowState) Sleep(d time.Duration) {
	if d <= 0 {
		return
	}
	ms := max(d.Milliseconds(), 1)
	seq := s.command(newEvent{Type: EventTimerStarted, Payload: mustJSON(timerStartedPayload{DurationMs: ms}), timerMs: ms}, "")
	ev, ok := s.results[seq]
	if !ok {
		runtime.Goexit() // the timer has not fired yet: stop here
	}
	s.advance(ev.CreatedAt)
}

type future struct {
	s        *workflowState
	seq      int
	activity string
}

func (f *future) Get(valuePtr any) error {
	ev, ok := f.s.results[f.seq]
	if !ok {
		runtime.Goexit() // no result yet: stop here; we run again when it arrives
	}
	f.s.advance(ev.CreatedAt)
	var p activityResultPayload
	if err := json.Unmarshal(ev.Payload, &p); err != nil {
		panic(err)
	}
	if ev.Type == EventActivityFailed {
		return &ActivityError{Activity: f.activity, Message: p.Error, Attempts: p.Attempts}
	}
	if valuePtr != nil && len(p.Result) > 0 {
		if err := json.Unmarshal(p.Result, valuePtr); err != nil {
			return fmt.Errorf("decode result of %s: %w", f.activity, err)
		}
	}
	return nil
}

// outcome is what one replay found.
type outcome struct {
	newEvents []newEvent
	done      bool            // the workflow function returned
	result    json.RawMessage // its result, when done without error
	err       error           // its error, when done with one
	nondet    string          // set if the code did not match the history
	panicked  string          // set if the code panicked
	stack     string
}

// executeWorkflow replays history through the workflow function.
func executeWorkflow(fn reflect.Value, id string, history []Event, optionsFor func(string) ActivityOptions) outcome {
	if len(history) == 0 || history[0].Type != EventWorkflowStarted {
		return outcome{panicked: "history does not start with WorkflowStarted"}
	}
	var started workflowStartedPayload
	if err := json.Unmarshal(history[0].Payload, &started); err != nil {
		return outcome{panicked: "bad WorkflowStarted payload: " + err.Error()}
	}
	s := &workflowState{
		workflowID: id,
		results:    map[int]Event{},
		nextSeq:    history[len(history)-1].Seq + 1,
		now:        history[0].CreatedAt,
		optionsFor: optionsFor,
	}
	for _, ev := range history {
		switch ev.Type {
		case EventActivityScheduled, EventTimerStarted:
			s.commands = append(s.commands, ev)
		case EventActivityCompleted, EventActivityFailed:
			var p activityResultPayload
			_ = json.Unmarshal(ev.Payload, &p)
			s.results[p.ScheduledSeq] = ev
		case EventTimerFired:
			var p timerFiredPayload
			_ = json.Unmarshal(ev.Payload, &p)
			s.results[p.ScheduledSeq] = ev
		}
	}

	args, err := decodeArgs(fn.Type(), started.Input)
	if err != nil {
		return outcome{done: true, err: fmt.Errorf("decode workflow input: %w", err)}
	}

	out := s.run(fn, args)
	if out.nondet == "" && out.panicked == "" && s.cmdIndex < len(s.commands) {
		// The code finished or is waiting, but history has steps it never asked for.
		next := s.commands[s.cmdIndex]
		out = outcome{nondet: fmt.Sprintf("history has %s at event %d that the code did not ask for", next.Type, next.Seq)}
	}
	if out.nondet == "" && out.panicked == "" {
		out.newEvents = s.newEvents
	}
	return out
}

// run calls the workflow function in its own goroutine, so that
// runtime.Goexit can stop it at the first step that is still waiting.
func (s *workflowState) run(fn reflect.Value, args []reflect.Value) outcome {
	var out outcome
	done := make(chan struct{})
	go func() {
		returned := false
		defer func() {
			if r := recover(); r != nil {
				if nd, ok := r.(nonDeterminismPanic); ok {
					out = outcome{nondet: nd.msg}
				} else {
					out = outcome{panicked: fmt.Sprint(r), stack: string(debug.Stack())}
				}
			} else if !returned {
				out = outcome{} // runtime.Goexit: the workflow is waiting
			}
			close(done)
		}()
		result, err := callFunc(fn, Context(s), args)
		returned = true
		out = outcome{done: true, result: result, err: err}
	}()
	<-done
	return out
}

// toCommit turns an outcome into the events to save and, if the run ended,
// its final state.
func (o outcome) toCommit() ([]newEvent, *finalState) {
	fail := func(msg string) ([]newEvent, *finalState) {
		return []newEvent{{Type: EventWorkflowFailed, Payload: mustJSON(workflowFailedPayload{Error: msg})}},
			&finalState{status: StatusFailed, errMsg: msg}
	}
	switch {
	case o.nondet != "":
		return fail(ErrNonDeterministic.Error() + ": " + o.nondet)
	case o.panicked != "":
		return fail("workflow panicked: " + o.panicked)
	case !o.done:
		return o.newEvents, nil
	case o.err != nil:
		events, final := fail(o.err.Error())
		return append(o.newEvents, events...), final
	default:
		ev := newEvent{Type: EventWorkflowCompleted, Payload: mustJSON(workflowCompletedPayload{Result: o.result})}
		return append(o.newEvents, ev), &finalState{status: StatusCompleted, result: o.result}
	}
}

// Replay runs a workflow function against a recorded history without a
// database or worker. Use it in tests before deploying changed workflow code:
// it returns an error wrapping ErrNonDeterministic if the new code would not
// match runs that are already in progress or finished.
func Replay(workflow any, history []Event) error {
	fn, err := checkSignature(workflow, wfContextType, "workflow")
	if err != nil {
		return err
	}
	out := executeWorkflow(fn, "replay", history, func(string) ActivityOptions { return ActivityOptions{} })
	if out.nondet != "" {
		return fmt.Errorf("%w: %s", ErrNonDeterministic, out.nondet)
	}
	if out.panicked != "" {
		return fmt.Errorf("waypoint: workflow panicked during replay: %s", out.panicked)
	}
	if n := len(history); n > 0 {
		last := history[n-1].Type
		if last == EventWorkflowCompleted || last == EventWorkflowFailed {
			if len(out.newEvents) > 0 {
				return fmt.Errorf("%w: code asked for %s after the recorded run had finished", ErrNonDeterministic, out.newEvents[0].Type)
			}
			if !out.done {
				return fmt.Errorf("%w: recorded run finished, but the code is still waiting", ErrNonDeterministic)
			}
		}
	}
	return nil
}
