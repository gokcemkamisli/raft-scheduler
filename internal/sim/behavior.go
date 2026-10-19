package sim

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"

	"github.com/gokcemkamisli/raft-scheduler/internal/sched"
)

// modelAttempts is MaxAttempts in model/Trace.cfg.
const modelAttempts = 3

// Applied is a command that has reached the scheduler, with its result.
type Applied struct {
	Command sched.Command
	Result  sched.Result
}

// Behavior runs plans and returns what their schedulers did as the TLA+ module TraceData, for
// model/Trace.tla.
//
// The model knows tasks but no workflows. So it gets only workflows with a single task, for
// which both are the same, and only those with as many attempts as the model has. Nor does it
// know results, so none may be too large.
func Behavior(plans []Plan) ([]byte, error) {
	var events bytes.Buffer
	tasks, tokens := 0, 0
	for _, p := range plans {
		r := Run(p, nil)
		if r.Violation != nil {
			return nil, r.Violation
		}
		names := map[uint64]int{} // of the tasks, by workflow
		for _, a := range r.Applied {
			c := a.Command
			if c.Kind != sched.Submit || a.Result.Status != sched.OK || len(c.Tasks) > 1 {
				continue
			}
			if t := c.Tasks[0]; t.MaxAttempts == modelAttempts && t.MaxResultBytes >= maxResult {
				tasks++
				names[a.Result.Workflow] = tasks
			}
		}
		leases := map[uint64]lease{} // by token
		for _, a := range r.Applied {
			if a.Command.Kind == sched.Claim && names[a.Result.Workflow] != 0 {
				leases[a.Result.Token] = lease{task: names[a.Result.Workflow]}
			}
		}
		for _, token := range sortedKeys(leases) {
			tokens++
			leases[token] = lease{leases[token].task, tokens}
		}
		for _, a := range r.Applied {
			if command := modelCommand(a, names, leases); command != "" {
				if events.Len() > 0 {
					events.WriteString(",\n")
				}
				fmt.Fprintf(&events, "  [accepted |-> %s, token |-> %d, command |-> [%s]]",
					truth(a.Result.Status == sched.OK), leases[a.Result.Token].token, command)
			}
		}
	}
	return fmt.Appendf(nil, "---- MODULE TraceData ----\nEXTENDS Integers\nTraceTasks == 1..%d\nTraceTokens == %d\nEvents == <<\n%s\n>>\n====\n", tasks, tokens, &events), nil
}

// lease has the names of a task and of its token in the model. The model counts tokens, so the
// name of a token is its rank.
type lease struct{ task, token int }

// modelCommand returns a command as the model knows it, or "" if it is about something else.
func modelCommand(a Applied, names map[uint64]int, leases map[uint64]lease) string {
	c := a.Command
	held := leases[c.Token]
	switch {
	case c.Kind == sched.Claim && leases[a.Result.Token].task != 0:
		return fmt.Sprintf(`kind |-> "claim", task |-> %d`, leases[a.Result.Token].task)
	case c.Kind == sched.Cancel && names[c.Workflow] != 0:
		return fmt.Sprintf(`kind |-> "cancel", task |-> %d`, names[c.Workflow])
	case c.Kind == sched.Renew && held.task != 0:
		return fmt.Sprintf(`kind |-> "renew", task |-> %d, token |-> %d`, held.task, held.token)
	case c.Kind == sched.Complete && held.task != 0:
		return fmt.Sprintf(`kind |-> "complete", task |-> %d, token |-> %d, success |-> %s`, held.task, held.token, truth(c.Success))
	case c.Kind != sched.Fire:
		return ""
	}
	held = leases[c.Timer.ID]
	switch {
	case c.Timer.Kind == sched.LeaseExpired && held.task != 0:
		return fmt.Sprintf(`kind |-> "expire", task |-> %d, token |-> %d, renewal |-> %d`, held.task, held.token, c.Timer.Version)
	case c.Timer.Kind == sched.AttemptExpired && held.task != 0:
		return fmt.Sprintf(`kind |-> "attempt timeout", task |-> %d, token |-> %d`, held.task, held.token)
	case c.Timer.Kind == sched.BackoffOver && names[c.Timer.ID] != 0:
		return fmt.Sprintf(`kind |-> "backoff over", task |-> %d, attempts |-> %d`, names[c.Timer.ID], c.Timer.Version)
	}
	return ""
}

func truth(b bool) string { return strings.ToUpper(strconv.FormatBool(b)) }
