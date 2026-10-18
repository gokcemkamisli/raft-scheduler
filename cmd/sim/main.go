// Command sim runs simulated clusters.
//
//	sim -runs 1000                       run a campaign over all profiles
//	sim -profile crash -seed 7           repeat one run
//	sim -plan failure.json -trace t.jsonl  repeat a plan and write its trace
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"

	"github.com/gokcemkamisli/raft-scheduler/internal/sim"
)

func main() {
	runs := flag.Int("runs", 0, "number of runs in a campaign")
	least := flag.Int("least", 1, "how often a campaign must reach every situation")
	profile := flag.String("profile", "", "fault profile, one of "+fmt.Sprint(sim.Profiles())+"; empty means all in a campaign")
	seed := flag.Uint64("seed", 1, "seed of a single run")
	planFile := flag.String("plan", "", "file with the plan of a single run")
	traceFile := flag.String("trace", "", "file for the trace of a single run")
	behavior := flag.String("behavior", "", "file for what the schedulers of the campaign did, as input for model/Trace.tla")
	shrunk := flag.String("shrunk", "failure.json", "file for the smallest failing plan")
	flag.Parse()

	var err error
	if *behavior != "" {
		err = writeBehavior(*behavior, *runs)
	} else if *runs > 0 {
		err = campaign(*profile, *runs, *least, *shrunk)
	} else {
		err = single(*profile, *seed, *planFile, *traceFile)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "sim:", err)
		os.Exit(1)
	}
}

func writeBehavior(file string, runs int) error {
	var plans []sim.Plan
	for i := range runs {
		p, err := sim.NewPlan(sim.Profiles()[i%len(sim.Profiles())], uint64(i+1))
		if err != nil {
			return err
		}
		plans = append(plans, p)
	}
	module, err := sim.Behavior(plans)
	if err != nil {
		return err
	}
	return os.WriteFile(file, module, 0o600)
}

func campaign(profile string, runs, least int, shrunk string) error {
	profiles := sim.Profiles()
	if profile != "" {
		profiles = []string{profile}
	}
	c, err := sim.RunCampaign(profiles, runs)
	if err != nil {
		return err
	}
	fmt.Printf("%d runs, %d failed\n\n", c.Runs, len(c.Failures))
	missed := 0
	for _, s := range sim.Situations() {
		fmt.Printf("%9d  %s\n", c.Coverage[s], s)
		if c.Coverage[s] < least {
			missed++
		}
	}
	if len(c.Failures) > 0 {
		f := c.Failures[0]
		fmt.Printf("\nrepeat with: go run ./cmd/sim -profile %s -seed %d\n", f.Plan.Profile, f.Plan.Seed)
		small := sim.Shrink(f.Plan, f.Violation.Check)
		data, err := json.MarshalIndent(small, "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(shrunk, data, 0o600); err != nil {
			return err
		}
		fmt.Printf("%d of %d faults are enough: go run ./cmd/sim -plan %s\n", len(small.Faults), len(f.Plan.Faults), shrunk)
		return f.Violation
	}
	if missed > 0 && profile == "" {
		return fmt.Errorf("%d situations were reached less than %d times", missed, least)
	}
	return nil
}

func single(profile string, seed uint64, planFile, traceFile string) (err error) {
	var plan sim.Plan
	if planFile != "" {
		data, err := os.ReadFile(planFile)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(data, &plan); err != nil {
			return fmt.Errorf("reading %s: %w", planFile, err)
		}
	} else if plan, err = sim.NewPlan(profile, seed); err != nil {
		return err
	}

	var result sim.Result
	if traceFile == "" {
		result = sim.Run(plan, nil)
	} else {
		f, err := os.Create(traceFile)
		if err != nil {
			return err
		}
		buffered := bufio.NewWriter(f)
		result = sim.Run(plan, buffered)
		if err := errors.Join(buffered.Flush(), f.Close()); err != nil {
			return err
		}
	}
	for _, s := range sim.Situations() {
		if n := result.Coverage[s]; n > 0 {
			fmt.Printf("%9d  %s\n", n, s)
		}
	}
	fmt.Printf("%d entries committed\n", result.Committed)
	if result.Violation != nil {
		return result.Violation
	}
	return nil
}
