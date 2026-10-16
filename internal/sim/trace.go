package sim

import (
	"fmt"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
)

// record writes one line of the trace.
func (w *world) record(kind string, n *node, data any) {
	if w.trace == nil {
		return
	}
	e := struct {
		N    int           `json:"n"`
		T    time.Duration `json:"t"`
		Node raft.MemberID `json:"node,omitempty"`
		Kind string        `json:"kind"`
		Data any           `json:"data,omitempty"`
	}{N: w.traced, T: w.now, Kind: kind, Data: data}
	if n != nil {
		e.Node = n.id
	}
	if m, ok := data.(raft.Message); ok {
		e.Data = struct {
			Type string
			raft.Message
		}{fmt.Sprintf("%T", m.Body)[len("raft."):], m}
	}
	w.traced++
	if err := w.trace.Encode(e); err != nil {
		panic(fmt.Sprintf("sim: writing trace: %v", err))
	}
}
