package sim

import (
	"math"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/internal/sched"
)

// Operation is what a client has asked for and what it was told, without how often it had
// to ask. Of a command, Session and Seq are set, and of a read, Workflow.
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

// command notes that a client asks for a command.
func (w *world) command(id, seq uint64, command []byte) *Operation {
	c, err := sched.DecodeCommand(command)
	if err != nil {
		panic(err)
	}
	op := &Operation{Session: id, Seq: seq, Command: c, Call: w.now, Return: never}
	w.history = append(w.history, op)
	return op
}

// answer notes an answer. Another copy may have had one before.
func (w *world) answer(op *Operation, r sched.Result) {
	if op.Return == never {
		op.Result, op.Return = r, w.now
	}
}

// answered returns the history without the operations that have no answer. If such a command
// has run nevertheless, others may have seen its effect, so it stays with the result that
// the log gives it. That can only make the history harder to explain.
func (w *world) answered() (history []Operation) {
	for _, op := range w.history {
		if op.Return == never {
			result, ok := w.oracle.results[numbered{op.Session, op.Seq}]
			if !ok {
				continue
			}
			op.Result = result
		}
		history = append(history, *op)
	}
	return history
}
