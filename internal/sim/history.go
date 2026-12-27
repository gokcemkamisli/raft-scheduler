package sim

import (
	"math"
	"slices"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/internal/sched"
)

// Operation is a command with Session and Seq, or a read of Workflow.
type Operation struct {
	Session, Seq uint64
	Command      sched.Command
	Result       sched.Result

	Workflow uint64
	Found    *sched.Workflow // nil if there was none

	Call   time.Duration // when the client asked first
	Return time.Duration // when it had the first answer, or never
}

const never = time.Duration(math.MaxInt64)

func (w *world) command(id, seq uint64, command []byte) *Operation {
	c, err := sched.DecodeCommand(command)
	if err != nil {
		panic(err)
	}
	op := &Operation{Session: id, Seq: seq, Command: c, Call: w.now, Return: never}
	w.history = append(w.history, op)
	return op
}

func (w *world) answer(op *Operation, r sched.Result) {
	if op.Return == never {
		op.Result, op.Return = r, w.now
	}
}

// answered leaves out operations without an answer. If such a command has run, others may have
// seen its effect, so it stays with the result from the log. That only makes the history
// harder to explain. It cannot have run after the next command of its session.
func (w *world) answered() (history []Operation) {
	next := map[uint64]time.Duration{} // when that command was answered
	for _, op := range slices.Backward(w.history) {
		if op.Return == never {
			result, ok := w.oracle.results[numbered{op.Session, op.Seq}]
			if !ok {
				continue
			}
			op.Result = result
			if bound, ok := next[op.Session]; ok {
				op.Return = bound
			}
		}
		if op.Seq != 0 {
			next[op.Session] = op.Return
		}
		history = append(history, *op)
	}
	slices.Reverse(history)
	return history
}
