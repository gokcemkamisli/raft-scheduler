package sim

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"time"
)

// Plan describes a run completely: together with the build it determines every
// event.
type Plan struct {
	Seed    uint64 `json:"seed"`
	Profile string `json:"profile"`

	Members int `json:"members"`
	// Spares join one after the other, each in place of another member.
	Spares         int           `json:"spares,omitempty"`
	MaxAppendBytes int           `json:"maxAppendBytes"`
	SegmentBytes   int           `json:"segmentBytes"`
	CompactBytes   int           `json:"compactBytes"`
	ChunkBytes     int           `json:"chunkBytes"`
	KeepEntries    uint64        `json:"keepEntries"`
	TotalBytes     int           `json:"totalBytes"` // that all workflows may take
	MaxDelay       time.Duration `json:"maxDelay"`
	// Steady gives every message the same delay. So messages that are sent together arrive
	// together and in order, as on a good connection.
	Steady bool `json:"steady,omitempty"`
	// Loss, Duplicates and Late are chances per thousand messages. A late one can arrive
	// several elections after it was sent.
	Loss       int `json:"loss"`
	Duplicates int `json:"duplicates"`
	Late       int `json:"late"`
	// ClockRates holds the speed of each member's clock in thousandths.
	ClockRates []int64 `json:"clockRates"`

	Faults []Fault `json:"faults"`
	// FaultsEnd is when all faults stop. By End the cluster must have recovered.
	FaultsEnd time.Duration `json:"faultsEnd"`
	End       time.Duration `json:"end"`
}

// FaultKind says what a fault does to a member.
type FaultKind string

const (
	// ProcessCrash stops the process. The page cache survives.
	ProcessCrash FaultKind = "process crash"
	// PowerLoss also loses a random part of what was not synced.
	PowerLoss FaultKind = "power loss"
	// DiskFails lets the member's next disk operation fail.
	DiskFails FaultKind = "disk fails"
	// Damage is a process crash that also changes a bit the member has synced.
	Damage FaultKind = "damage"
	// Cut blocks links between the member and its peers.
	Cut FaultKind = "cut"
	// Slow holds back messages to the member, the later ones for longer, like a queue that
	// fills up. What arrives was sent up to seconds ago.
	Slow FaultKind = "slow"
	// Stall delays the member's next turn.
	Stall FaultKind = "stall"
	// Suspend is a stall during which the member's clock stands still too.
	Suspend FaultKind = "suspend"
)

// Fault happens once: at the time At, or if When is set, when a member first
// reaches that situation after At.
type Fault struct {
	Kind FaultKind     `json:"kind"`
	At   time.Duration `json:"at"`
	// For is how long the member is down, cut off, slowed down or stalled.
	For time.Duration `json:"for"`
	// Node is the member to hit. With When, it is the member in the situation.
	Node int       `json:"node"`
	When Situation `json:"when,omitempty"`
	// Skip ignores that many occurrences of the situation.
	Skip int `json:"skip,omitempty"`

	// For Cut: the other ends, and which directions are blocked. The member itself may
	// be among them, which changes nothing.
	Peers    []int `json:"peers,omitempty"`
	Inbound  bool  `json:"inbound,omitempty"`
	Outbound bool  `json:"outbound,omitempty"`
}

// profiles steer the generator towards different situations.
var profiles = map[string]func(*rand.Rand, *Plan){
	"crash": func(r *rand.Rand, p *Plan) {
		for range 4 + r.IntN(8) {
			p.Faults = append(p.Faults, randomCrash(r, p))
		}
		for n := range r.IntN((p.Members + 1) / 2) { // Always a minority.
			p.Faults = append(p.Faults, Fault{Kind: Damage, At: during(r, p), For: time.Second, Node: n})
		}
		if r.IntN(3) == 0 { // The power fails for the whole cluster.
			at := during(r, p)
			for n := range p.Members {
				p.Faults = append(p.Faults, Fault{Kind: PowerLoss, At: at, For: between(r, time.Second, 3*time.Second), Node: n})
			}
		}
	},
	"partition": func(r *rand.Rand, p *Plan) {
		for range 3 + r.IntN(6) {
			p.Faults = append(p.Faults, randomCut(r, p))
		}
		for range r.IntN(4) {
			p.Faults = append(p.Faults, randomStall(r, p))
		}
	},
	"mixed": func(r *rand.Rand, p *Plan) {
		for range 3 + r.IntN(5) {
			p.Faults = append(p.Faults, randomCrash(r, p), randomCut(r, p))
		}
	},
	"figure8": buildFigure8,
	// Messages arrive together, so a leader gets several rejections in one turn.
	"steady": func(r *rand.Rand, p *Plan) {
		buildFigure8(r, p)
		p.Steady, p.Late = true, 0
	},
	// Members are replaced one by one. A leader that has just proposed a change is often cut
	// off or crashes, so the next one may never have heard of it and propose another.
	"replace": func(r *rand.Rand, p *Plan) {
		p.Spares, p.FaultsEnd, p.End = 2+r.IntN(3), 20*time.Second, 35*time.Second
		if r.IntN(3) == 0 {
			p.Faults = append(p.Faults, Fault{Kind: Damage, At: during(r, p), For: time.Second, Node: r.IntN(p.Members)})
		}
		for range 3 + r.IntN(4) {
			cut, crash := randomCut(r, p), randomCrash(r, p)
			cut.When, crash.When = ChangeProposed, ChangeProposed
			p.Faults = append(p.Faults, cut, crash, randomCut(r, p), randomCrash(r, p))
		}
	},
	// Each round builds two rival removals. The first leader is cut off with its own. The
	// next one cannot reach some of the others either, and proposes another removal with the
	// rest. Then the first one comes back and finds those that have heard of neither. Each
	// removal lowers the quorum, so both leaders may find one.
	"rivals": func(r *rand.Rand, p *Plan) {
		const round = 8 * time.Second
		p.Members, p.Spares, p.FaultsEnd, p.End = 3, 4, 4*round, 4*round+16*time.Second
		everyone := r.Perm(p.nodes())
		for i := range time.Duration(4) {
			p.Faults = append(p.Faults, Fault{
				Kind: Cut, At: i * round, When: RemovalProposed, For: between(r, 2*time.Second, 4*time.Second),
				Peers: everyone, Inbound: true, Outbound: true,
			})
			for _, when := range []Situation{LeaderElected, LeaderAtRisk} {
				p.Faults = append(p.Faults, Fault{
					Kind: Cut, At: i*round + time.Second, When: when, For: between(r, 3*time.Second, 6*time.Second),
					Peers: r.Perm(p.nodes())[:3], Inbound: true, Outbound: true,
				})
			}
		}
	},
	// Each round builds a stale read. Answers reach the leader late, then it can no longer
	// send. The others elect a new leader, but the old one keeps hearing from its followers
	// and does not step down. Its proof that it leads must not come from these answers.
	"stale": func(r *rand.Rand, p *Plan) {
		const round = 9 * time.Second
		p.FaultsEnd, p.End = 3*round, 3*round+12*time.Second
		for i := range time.Duration(3) {
			p.Faults = append(p.Faults, Fault{
				Kind: Slow, At: i * round, When: ReadAnswered, For: round - time.Second,
			}, Fault{
				Kind: Cut, At: i*round + between(r, 3*time.Second, 5*time.Second), When: ReadAnswered,
				For: between(r, 2*time.Second, 4*time.Second), Peers: r.Perm(p.Members), Outbound: true,
			})
		}
	},
}

// buildFigure8 builds Figure 8 of the paper in each round. The first leader's entries stay on
// a minority, and the second one has nothing but its no-op. The next one spreads the old
// entries and crashes once a majority has them, so the second can overwrite them. Messages
// with one entry keep the no-op of a term behind the old entries.
func buildFigure8(r *rand.Rand, p *Plan) {
	p.Members, p.MaxAppendBytes, p.FaultsEnd, p.End = 5, 0, 40*time.Second, 55*time.Second
	p.MaxDelay = between(r, 2*time.Millisecond, 15*time.Millisecond)
	for range 8 {
		for _, peers := range []int{4, 5} {
			p.Faults = append(p.Faults, Fault{
				Kind: Cut, When: LeaderElected, For: between(r, 1500*time.Millisecond, 3*time.Second),
				Peers: r.Perm(5)[:peers], Inbound: true, Outbound: true,
			})
		}
		crash := randomCrash(r, p)
		crash.At, crash.For, crash.When, crash.Skip = 0, 5*time.Second, OldTermOnMajority, 0
		// A member that sleeps through elections finds several candidates at once.
		p.Faults = append(p.Faults, crash, randomStall(r, p))
	}
}

// nodes returns the number of members that ever belong to the cluster.
func (p Plan) nodes() int { return p.Members + p.Spares }

// Profiles returns the names of all profiles.
func Profiles() []string { return slices.Sorted(maps.Keys(profiles)) }

// NewPlan generates the plan for a seed.
func NewPlan(profile string, seed uint64) (Plan, error) {
	fill, ok := profiles[profile]
	if !ok {
		return Plan{}, fmt.Errorf("unknown profile %q, want one of %q", profile, Profiles())
	}
	r := random(seed, forPlan, 0, 0)
	p := Plan{
		Seed: seed, Profile: profile,
		Members:        3 + 2*r.IntN(2),
		MaxAppendBytes: []int{0, 100, 1 << 20}[r.IntN(3)],
		SegmentBytes:   []int{1, 40_000, 1 << 20}[r.IntN(3)],
		CompactBytes:   []int{300, 3000, 1 << 30}[r.IntN(3)],
		ChunkBytes:     []int{1000, 1 << 20}[r.IntN(2)],
		KeepEntries:    []uint64{0, 3, 50}[r.IntN(3)],
		TotalBytes:     []int{3000, 1 << 20}[r.IntN(2)],
		MaxDelay:       between(r, 2*time.Millisecond, 80*time.Millisecond),
		Steady:         r.IntN(3) == 0,
		Loss:           r.IntN(60),
		Duplicates:     r.IntN(60),
		Late:           r.IntN(100),
		FaultsEnd:      12 * time.Second,
		End:            24 * time.Second,
	}
	fill(r, &p)
	for range p.nodes() {
		p.ClockRates = append(p.ClockRates, 900+r.Int64N(200))
	}
	return p, nil
}

func randomCrash(r *rand.Rand, p *Plan) Fault {
	f := Fault{Kind: ProcessCrash, At: during(r, p), For: between(r, 50*time.Millisecond, 3*time.Second)}
	switch r.IntN(5) {
	case 0, 1:
		f.Kind = PowerLoss
	case 2:
		f.Kind = DiskFails
	}
	if r.IntN(4) > 0 {
		f.When, f.Skip = crashPoints[r.IntN(len(crashPoints))], r.IntN(4)
	} else {
		f.Node = r.IntN(p.nodes())
	}
	return f
}

func randomCut(r *rand.Rand, p *Plan) Fault {
	f := Fault{Kind: Cut, At: during(r, p), For: between(r, 100*time.Millisecond, 4*time.Second), Node: r.IntN(p.nodes())}
	f.Peers = r.Perm(p.nodes())[:1+r.IntN(p.nodes())]
	direction := r.IntN(4)
	f.Inbound, f.Outbound = direction != 0, direction != 1
	return f
}

func randomStall(r *rand.Rand, p *Plan) Fault {
	kind := []FaultKind{Stall, Suspend}[r.IntN(2)]
	return Fault{Kind: kind, At: during(r, p), For: between(r, 100*time.Millisecond, 3*time.Second), Node: r.IntN(p.nodes())}
}

func during(r *rand.Rand, p *Plan) time.Duration { return between(r, 0, p.FaultsEnd) }

func between(r *rand.Rand, low, high time.Duration) time.Duration {
	return low + time.Duration(r.Int64N(int64(high-low)))
}

// purpose is what random numbers are for.
type purpose uint64

const (
	forPlan purpose = iota
	forElections
	forPowerLoss
	forMessages
	forFailedSyncs
	forDamage
	forRequests
	forClients
	forOperator
)

// random returns the generator for the decision that a and b number among those with the
// same purpose. Decisions do not share a stream, so removing one fault from a plan leaves
// the others as they were.
func random(seed uint64, p purpose, a, b uint64) *rand.Rand {
	const odd = 0x9e3779b97f4a7c15
	return rand.New(rand.NewPCG(seed, ((uint64(p)*odd+a)*odd+b)*odd))
}
