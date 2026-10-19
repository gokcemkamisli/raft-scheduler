package server

import (
	"fmt"

	raftv1 "github.com/gokcemkamisli/raft-scheduler/internal/pb/raft/v1"
	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
)

func encodeMessage(m raft.Message) *raftv1.SendRequest {
	r := &raftv1.SendRequest{From: uint64(m.From), To: uint64(m.To), Term: m.Term}
	switch b := m.Body.(type) {
	case raft.PreVote:
		r.Body = &raftv1.SendRequest_PreVote{PreVote: &raftv1.PreVote{LastLogIndex: b.LastLogIndex, LastLogTerm: b.LastLogTerm}}
	case raft.PreVoteReply:
		r.Body = &raftv1.SendRequest_PreVoteReply{PreVoteReply: &raftv1.PreVoteReply{VoteGranted: b.VoteGranted}}
	case raft.RequestVote:
		r.Body = &raftv1.SendRequest_RequestVote{RequestVote: &raftv1.RequestVote{
			LastLogIndex: b.LastLogIndex, LastLogTerm: b.LastLogTerm, LeadershipTransfer: b.LeadershipTransfer,
		}}
	case raft.RequestVoteReply:
		r.Body = &raftv1.SendRequest_RequestVoteReply{RequestVoteReply: &raftv1.RequestVoteReply{VoteGranted: b.VoteGranted}}
	case raft.AppendEntries:
		a := &raftv1.AppendEntries{PrevLogIndex: b.PrevLogIndex, PrevLogTerm: b.PrevLogTerm, LeaderCommit: b.LeaderCommit, Round: b.Round}
		for _, e := range b.Entries {
			a.Entries = append(a.Entries, &raftv1.Entry{Index: e.Index, Term: e.Term, Kind: uint32(e.Kind), Data: e.Data})
		}
		r.Body = &raftv1.SendRequest_AppendEntries{AppendEntries: a}
	case raft.AppendEntriesReply:
		r.Body = &raftv1.SendRequest_AppendEntriesReply{AppendEntriesReply: &raftv1.AppendEntriesReply{
			Success: b.Success, MatchIndex: b.MatchIndex, PrevLogIndex: b.PrevLogIndex,
			ConflictTerm: b.ConflictTerm, ConflictIndex: b.ConflictIndex, Round: b.Round,
		}}
	case raft.InstallSnapshot:
		r.Body = &raftv1.SendRequest_InstallSnapshot{InstallSnapshot: &raftv1.InstallSnapshot{
			LastIncludedIndex: b.LastIncludedIndex, LastIncludedTerm: b.LastIncludedTerm, Configuration: b.Configuration.Encode(),
			Offset: uint64(b.Offset), Data: b.Data, Done: b.Done, Round: b.Round,
		}}
	case raft.InstallSnapshotReply:
		r.Body = &raftv1.SendRequest_InstallSnapshotReply{InstallSnapshotReply: &raftv1.InstallSnapshotReply{
			LastIncludedIndex: b.LastIncludedIndex, Offset: uint64(b.Offset), NextOffset: uint64(b.NextOffset), Round: b.Round,
		}}
	case raft.StaleTerm:
		r.Body = &raftv1.SendRequest_StaleTerm{StaleTerm: &raftv1.StaleTerm{}}
	case raft.TimeoutNow:
		r.Body = &raftv1.SendRequest_TimeoutNow{TimeoutNow: &raftv1.TimeoutNow{}}
	}
	return r
}

func decodeMessage(r *raftv1.SendRequest) (raft.Message, error) {
	m := raft.Message{From: raft.MemberID(r.GetFrom()), To: raft.MemberID(r.GetTo()), Term: r.GetTerm()}
	switch b := r.GetBody().(type) {
	case *raftv1.SendRequest_PreVote:
		m.Body = raft.PreVote{LastLogIndex: b.PreVote.GetLastLogIndex(), LastLogTerm: b.PreVote.GetLastLogTerm()}
	case *raftv1.SendRequest_PreVoteReply:
		m.Body = raft.PreVoteReply{VoteGranted: b.PreVoteReply.GetVoteGranted()}
	case *raftv1.SendRequest_RequestVote:
		v := b.RequestVote
		m.Body = raft.RequestVote{LastLogIndex: v.GetLastLogIndex(), LastLogTerm: v.GetLastLogTerm(), LeadershipTransfer: v.GetLeadershipTransfer()}
	case *raftv1.SendRequest_RequestVoteReply:
		m.Body = raft.RequestVoteReply{VoteGranted: b.RequestVoteReply.GetVoteGranted()}
	case *raftv1.SendRequest_AppendEntries:
		a := b.AppendEntries
		entries := raft.AppendEntries{PrevLogIndex: a.GetPrevLogIndex(), PrevLogTerm: a.GetPrevLogTerm(), LeaderCommit: a.GetLeaderCommit(), Round: a.GetRound()}
		for _, e := range a.GetEntries() {
			entries.Entries = append(entries.Entries, raft.Entry{Index: e.GetIndex(), Term: e.GetTerm(), Kind: raft.EntryKind(e.GetKind()), Data: e.GetData()})
		}
		m.Body = entries
	case *raftv1.SendRequest_AppendEntriesReply:
		a := b.AppendEntriesReply
		m.Body = raft.AppendEntriesReply{
			Success: a.GetSuccess(), MatchIndex: a.GetMatchIndex(), PrevLogIndex: a.GetPrevLogIndex(),
			ConflictTerm: a.GetConflictTerm(), ConflictIndex: a.GetConflictIndex(), Round: a.GetRound(),
		}
	case *raftv1.SendRequest_InstallSnapshot:
		s := b.InstallSnapshot
		configuration, err := raft.DecodeConfiguration(s.GetConfiguration())
		if err != nil {
			return m, err
		}
		m.Body = raft.InstallSnapshot{
			LastIncludedIndex: s.GetLastIncludedIndex(), LastIncludedTerm: s.GetLastIncludedTerm(), Configuration: configuration,
			Offset: int(s.GetOffset()), Data: s.GetData(), Done: s.GetDone(), Round: s.GetRound(),
		}
	case *raftv1.SendRequest_InstallSnapshotReply:
		s := b.InstallSnapshotReply
		m.Body = raft.InstallSnapshotReply{
			LastIncludedIndex: s.GetLastIncludedIndex(), Offset: int(s.GetOffset()), NextOffset: int(s.GetNextOffset()), Round: s.GetRound(),
		}
	case *raftv1.SendRequest_StaleTerm:
		m.Body = raft.StaleTerm{}
	case *raftv1.SendRequest_TimeoutNow:
		m.Body = raft.TimeoutNow{}
	default:
		return m, fmt.Errorf("message without a known body: %T", b)
	}
	return m, nil
}
