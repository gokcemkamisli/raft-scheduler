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

type Applied struct {
	Command sched.Command
	Result  sched.Result
}

// Behavior returns what the schedulers did as the module TraceData, for model/Trace.tla. The
// model knows neither workflows nor results. So it gets only workflows with one task, with as
// many attempts as the model has and room for every result.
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

// lease has the names in the model, where a token is a rank.
type lease struct{ task, token int }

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
