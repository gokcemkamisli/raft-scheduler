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

// CommandKind says what a Command does. The functions below describe each kind.
type CommandKind byte

// The kinds of commands.
const (
	Submit CommandKind = iota + 1
	Cancel
	Claim
	Renew
	Complete
	Fire
)

// Command is a decoded command.
type Command struct {
	Kind     CommandKind
	Tasks    []TaskSpec // of Submit
	Workflow uint64     // of Cancel
	Types    []string   // of Claim
	Token    uint64     // of Renew and Complete
	Success  bool       // of Complete
	Result   []byte     // of Complete
	Timer    Timer      // of Fire
}

// SubmitWorkflow creates a workflow. Its ID is in the Result.
func SubmitWorkflow(tasks []TaskSpec) []byte {
	return Command{Kind: Submit, Tasks: tasks}.encode()
}

// CancelWorkflow ends a workflow that is running.
func CancelWorkflow(id uint64) []byte {
	return Command{Kind: Cancel, Workflow: id}.encode()
}

// ClaimTask leases the task of one of the types that has been ready for longest. The
// Result holds the task and the token of the lease.
func ClaimTask(types []string) []byte { return Command{Kind: Claim, Types: types}.encode() }

// RenewLease starts the time of a lease again.
func RenewLease(token uint64) []byte { return Command{Kind: Renew, Token: token}.encode() }

// CompleteTask ends the attempt that holds a lease. The result of a failed attempt is an
// error message.
func CompleteTask(token uint64, success bool, result []byte) []byte {
	return Command{Kind: Complete, Token: token, Success: success, Result: result}.encode()
}

// TimerFired says that the time of an armed timer has passed. Only the leader measures it.
func TimerFired(t Timer) []byte { return Command{Kind: Fire, Timer: t}.encode() }

func (c Command) encode() []byte {
	var e encoder
	e.byte(byte(c.Kind))
	switch c.Kind {
	case Submit:
		e.int(len(c.Tasks))
		for _, t := range c.Tasks {
			t.encodeSpec(&e)
		}
	case Cancel:
		e.uint(c.Workflow)
	case Claim:
		e.int(len(c.Types))
		for _, t := range c.Types {
			e.string(t)
		}
	case Renew:
		e.uint(c.Token)
	case Complete:
		e.uint(c.Token)
		e.bool(c.Success)
		e.bytes(c.Result)
	case Fire:
		e.byte(byte(c.Timer.Kind))
		e.uint(c.Timer.ID)
		e.int(c.Timer.Task)
		e.uint(c.Timer.Version)
	default:
		panic(fmt.Sprintf("sched: unknown command %d", c.Kind))
	}
	return e
}

// DecodeCommand reads what one of the functions above has returned.
func DecodeCommand(b []byte) (Command, error) {
	d := decoder{rest: b}
	c := Command{Kind: CommandKind(d.byte())}
	switch c.Kind {
	case Submit:
		for range d.length() {
			c.Tasks = append(c.Tasks, decodeTaskSpec(&d))
		}
	case Cancel:
		c.Workflow = d.uint()
	case Claim:
		for range d.length() {
			c.Types = append(c.Types, d.string())
		}
	case Renew:
		c.Token = d.uint()
	case Complete:
		c.Token, c.Success, c.Result = d.uint(), d.bool(), d.bytes()
	case Fire:
		c.Timer = Timer{Kind: TimerKind(d.byte()), ID: d.uint(), Task: d.int(), Version: d.uint()}
	default:
		return Command{}, errMalformed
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
		t.Dependencies = append(t.Dependencies, d.int())
	}
	t.MaxAttempts, t.MaxResultBytes = d.int(), d.int()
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
	r := Result{Status: Status(d.byte()), Workflow: d.uint(), Task: d.int(), Token: d.uint()}
	return r, d.end()
}
