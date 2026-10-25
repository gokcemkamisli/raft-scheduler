package server

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	schedulerv1 "github.com/gokcemkamisli/raft-scheduler/internal/pb/scheduler/v1"
	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
)

const maxAddressBytes = 300 // a DNS name with a port

type operatorAPI struct {
	schedulerv1.UnimplementedOperatorServiceServer
	*Server
}

func (a operatorAPI) GetMember(ctx context.Context, _ *schedulerv1.GetMemberRequest) (*schedulerv1.GetMemberResponse, error) {
	return runInLoop(ctx, a.Server, 0, func(done func(*schedulerv1.GetMemberResponse, error)) error {
		r := &schedulerv1.GetMemberResponse{Id: uint64(a.identity.Member), Cluster: a.identity.Cluster}
		if a.member != nil {
			s := a.member.raft.Status()
			r.Leading, r.Term, r.CommitIndex, r.LastApplied = s.Role == raft.Leader, s.CurrentTerm, s.CommitIndex, s.LastApplied
			for _, m := range a.member.raft.Configuration().Members {
				r.Members = append(r.Members, &schedulerv1.Member{Id: uint64(m.ID), Address: m.Address, Learner: m.Learner})
			}
		}
		done(r, nil)
		return nil
	})
}

func (a operatorAPI) Bootstrap(ctx context.Context, _ *schedulerv1.BootstrapRequest) (*schedulerv1.BootstrapResponse, error) {
	return runInLoop(ctx, a.Server, 0, func(done func(*schedulerv1.BootstrapResponse, error)) error {
		err := a.bootstrap()
		done(&schedulerv1.BootstrapResponse{}, err)
		if errors.Is(err, ErrBelongsToCluster) {
			return nil
		}
		return err
	})
}

func (a operatorAPI) change(ctx context.Context, c raft.Change) error {
	_, err := callMember(ctx, a.Server, 0, func(m *member, done func(struct{}, error)) {
		m.replica.Change(c, func(err error) { done(struct{}{}, err) })
	})
	return err
}

func (a operatorAPI) AddMember(ctx context.Context, r *schedulerv1.AddMemberRequest) (*schedulerv1.AddMemberResponse, error) {
	if n := len(r.GetAddress()); n == 0 || n > maxAddressBytes {
		return nil, status.Errorf(codes.InvalidArgument, "address of %d bytes, want 1 to %d", n, maxAddressBytes)
	}
	err := a.change(ctx, raft.Change{Kind: raft.AddLearner, ID: raft.MemberID(r.GetId()), Address: r.GetAddress()})
	return &schedulerv1.AddMemberResponse{}, err
}

func (a operatorAPI) PromoteMember(ctx context.Context, r *schedulerv1.PromoteMemberRequest) (*schedulerv1.PromoteMemberResponse, error) {
	err := a.change(ctx, raft.Change{Kind: raft.Promote, ID: raft.MemberID(r.GetId())})
	return &schedulerv1.PromoteMemberResponse{}, err
}

func (a operatorAPI) RemoveMember(ctx context.Context, r *schedulerv1.RemoveMemberRequest) (*schedulerv1.RemoveMemberResponse, error) {
	err := a.change(ctx, raft.Change{Kind: raft.Remove, ID: raft.MemberID(r.GetId())})
	return &schedulerv1.RemoveMemberResponse{}, err
}

// TransferLeadership returns before another member leads.
func (a operatorAPI) TransferLeadership(ctx context.Context, _ *schedulerv1.TransferLeadershipRequest) (*schedulerv1.TransferLeadershipResponse, error) {
	_, err := callMember(ctx, a.Server, 0, func(m *member, done func(struct{}, error)) { done(struct{}{}, m.replica.TransferLeadership()) })
	return &schedulerv1.TransferLeadershipResponse{}, err
}
