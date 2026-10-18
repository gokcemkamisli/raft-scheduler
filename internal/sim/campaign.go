package sim

import (
	"runtime"
	"sync"
)

// Campaign is the outcome of many runs.
type Campaign struct {
	Runs     int
	Coverage map[Situation]int
	// Failures holds the plans that violated a check, in the order of their seeds.
	Failures []Failure
}

// Failure is a plan with the violation it causes.
type Failure struct {
	Plan      Plan
	Violation *Violation
}

// RunCampaign runs seeds 1 to runs with the profiles in turn. A run depends only on
// its own profile and seed, never on the others.
func RunCampaign(profiles []string, runs int) (Campaign, error) {
	plans := make([]Plan, runs)
	for i := range plans {
		p, err := NewPlan(profiles[i%len(profiles)], uint64(i+1))
		if err != nil {
			return Campaign{}, err
		}
		plans[i] = p
	}

	results := make([]Result, runs)
	next := make(chan int)
	var wg sync.WaitGroup
	for range runtime.GOMAXPROCS(0) {
		wg.Go(func() {
			for i := range next {
				results[i] = Run(plans[i], nil)
				results[i].History, results[i].Applied = nil, nil // Nobody needs those of thousands of runs.
			}
		})
	}
	for i := range plans {
		next <- i
	}
	close(next)
	wg.Wait()

	c := Campaign{Runs: runs, Coverage: map[Situation]int{}}
	for i, r := range results {
		for s, n := range r.Coverage {
			c.Coverage[s] += n
		}
		if r.Violation != nil {
			c.Failures = append(c.Failures, Failure{plans[i], r.Violation})
		}
	}
	return c, nil
}

// Shrink returns a plan with fewer faults that violates the same check. It removes
// ever smaller groups of faults (delta debugging), then the background noise.
func Shrink(p Plan, check string) Plan {
	fails := func(p Plan) bool {
		v := Run(p, nil).Violation
		return v != nil && v.Check == check
	}
	for size := len(p.Faults); size > 0; size /= 2 {
		for at := 0; at < len(p.Faults); {
			smaller := p
			smaller.Faults = append(append([]Fault(nil), p.Faults[:at]...), p.Faults[min(at+size, len(p.Faults)):]...)
			if fails(smaller) {
				p = smaller
			} else {
				at += size
			}
		}
	}
	for _, simplify := range []func(*Plan){
		func(p *Plan) { p.Loss = 0 },
		func(p *Plan) { p.Duplicates = 0 },
		func(p *Plan) { p.Late = 0 },
	} {
		simpler := p
		if simplify(&simpler); fails(simpler) {
			p = simpler
		}
	}
	return p
}
