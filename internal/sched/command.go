package sched

import "fmt"

// TaskSpec is what a client says about a task.
type TaskSpec struct {
	Type    string // The workers that run it claim this type.
	Payload []byte
	// Dependencies are the positions of earlier tasks of the workflow. As they are
	// earlier, there cannot be a cycle.
	Dependencies   []int
	MaxAttempts    int
	MaxResultBytes int // also bounds the error message of a failed attempt
}

type commandKind byte

const (
	submitWorkflow commandKind = iota + 1
	cancelWorkflow
	claimTask
	renewLease
	completeTask
	timerFired
)

// command is a decoded command. Each kind uses only some of the fields.
type command struct {
	kind     commandKind
	tasks    []TaskSpec
	workflow uint64
	types    []string
	token    uint64
	success  bool
	result   []byte
	timer    Timer
}

// SubmitWorkflow creates a workflow. Its ID is in the Result.
func SubmitWorkflow(tasks []TaskSpec) []byte {
	return command{kind: submitWorkflow, tasks: tasks}.encode()
}

// CancelWorkflow ends a workflow that is running.
func CancelWorkflow(id uint64) []byte {
	return command{kind: cancelWorkflow, workflow: id}.encode()
}

// ClaimTask leases the task of one of the types that has been ready for longest. The
// Result holds the task and the token of the lease.
func ClaimTask(types []string) []byte { return command{kind: claimTask, types: types}.encode() }

// RenewLease starts the time of a lease again.
func RenewLease(token uint64) []byte { return command{kind: renewLease, token: token}.encode() }

// CompleteTask ends the attempt that holds a lease. The result of a failed attempt is an
// error message.
func CompleteTask(token uint64, success bool, result []byte) []byte {
	return command{kind: completeTask, token: token, success: success, result: result}.encode()
}

// TimerFired says that the time of an armed timer has passed. Only the leader measures it.
func TimerFired(t Timer) []byte { return command{kind: timerFired, timer: t}.encode() }

func (c command) encode() []byte {
	var e encoder
	e.byte(byte(c.kind))
	switch c.kind {
	case submitWorkflow:
		e.int(len(c.tasks))
		for _, t := range c.tasks {
			t.encodeSpec(&e)
		}
	case cancelWorkflow:
		e.uint(c.workflow)
	case claimTask:
		e.int(len(c.types))
		for _, t := range c.types {
			e.string(t)
		}
	case renewLease:
		e.uint(c.token)
	case completeTask:
		e.uint(c.token)
		e.bool(c.success)
		e.bytes(c.result)
	case timerFired:
		e.byte(byte(c.timer.Kind))
		e.uint(c.timer.ID)
		e.int(c.timer.Task)
		e.uint(c.timer.Version)
	default:
		panic(fmt.Sprintf("sched: unknown command %d", c.kind))
	}
	return e
}

func decodeCommand(b []byte) (command, error) {
	d := decoder{rest: b}
	c := command{kind: commandKind(d.byte())}
	switch c.kind {
	case submitWorkflow:
		for range d.length() {
			c.tasks = append(c.tasks, decodeTaskSpec(&d))
		}
	case cancelWorkflow:
		c.workflow = d.uint()
	case claimTask:
		for range d.length() {
			c.types = append(c.types, d.string())
		}
	case renewLease:
		c.token = d.uint()
	case completeTask:
		c.token, c.success, c.result = d.uint(), d.bool(), d.bytes()
	case timerFired:
		c.timer = Timer{Kind: TimerKind(d.byte()), ID: d.uint(), Task: d.int(maxInt), Version: d.uint()}
	default:
		return command{}, errMalformed
	}
	return c, d.end()
}

func (t TaskSpec) encodeSpec(e *encoder) {
	e.string(t.Type)
	e.bytes(t.Payload)
	e.int(len(t.Dependencies))
	for _, dependency := range t.Dependencies {
		e.int(dependency)
	}
	e.int(t.MaxAttempts)
	e.int(t.MaxResultBytes)
}

func decodeTaskSpec(d *decoder) TaskSpec {
	t := TaskSpec{Type: d.string(), Payload: d.bytes()}
	for range d.length() {
		t.Dependencies = append(t.Dependencies, d.int(maxInt))
	}
	t.MaxAttempts, t.MaxResultBytes = d.int(maxInt), d.int(maxInt)
	return t
}

// Status says what became of a command.
type Status byte

const (
	// OK means that the command did what it is for.
	OK Status = iota + 1
	// Invalid means that the command breaks a limit or cannot be decoded.
	Invalid
	// NotFound means that there is no such workflow, or that it has been removed.
	NotFound
	// NotRunning means that the workflow has already ended.
	NotRunning
	// StaleLease means that the lease has ended. Nothing the worker did counts.
	StaleLease
	// OverCapacity means that there is no room for the workflow now.
	OverCapacity
)

// Result is the outcome of a command.
type Result struct {
	Status Status
	// For SubmitWorkflow the workflow, for ClaimTask also the position of the task and the
	// token of its lease.
	Workflow uint64
	Task     int
	Token    uint64
}

func (r Result) encode() []byte {
	var e encoder
	e.byte(byte(r.Status))
	e.uint(r.Workflow)
	e.int(r.Task)
	e.uint(r.Token)
	return e
}

// DecodeResult reads what Apply has returned.
func DecodeResult(b []byte) (Result, error) {
	d := decoder{rest: b}
	r := Result{Status: Status(d.byte()), Workflow: d.uint(), Task: d.int(maxInt), Token: d.uint()}
	return r, d.end()
}
