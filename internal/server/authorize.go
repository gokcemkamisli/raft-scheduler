package server

import (
	"context"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/gokcemkamisli/raft-scheduler/internal/certs"
	schedulerv1 "github.com/gokcemkamisli/raft-scheduler/internal/pb/scheduler/v1"
)

// authorize names what a client may do, so that a service that somebody adds is closed to it.
func authorize(ctx context.Context, method string) error {
	if strings.HasPrefix(method, "/"+schedulerv1.SchedulerService_ServiceDesc.ServiceName+"/") || certs.FromMember(ctx) {
		return nil
	}
	return status.Error(codes.PermissionDenied, "this needs the certificate of a member")
}

func authorizeCall(ctx context.Context, request any, i *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	if err := authorize(ctx, i.FullMethod); err != nil {
		return nil, err
	}
	return next(ctx, request)
}

func authorizeStream(server any, stream grpc.ServerStream, i *grpc.StreamServerInfo, next grpc.StreamHandler) error {
	if err := authorize(stream.Context(), i.FullMethod); err != nil {
		return err
	}
	return next(server, stream)
}
