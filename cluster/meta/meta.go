// Package meta serves the versioned shard map.
package meta

import (
	"context"
	"sync"

	"github.com/Srihari87/shardline/cluster/kvpb"
	"github.com/Srihari87/shardline/cluster/shardmap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Server struct {
	kvpb.UnimplementedMetaServer
	mu sync.RWMutex
	m  *kvpb.ShardMap
}

// New starts from an initial, valid map.
func New(initial *kvpb.ShardMap) (*Server, error) {
	if err := shardmap.Validate(initial); err != nil {
		return nil, err
	}
	return &Server{m: shardmap.Clone(initial)}, nil
}

func (s *Server) GetShardMap(context.Context, *kvpb.GetShardMapRequest) (*kvpb.ShardMap, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return shardmap.Clone(s.m), nil
}

// SetShardMap accepts only version current+1, so two concurrent updates
// cannot silently overwrite each other.
func (s *Server) SetShardMap(_ context.Context, req *kvpb.SetShardMapRequest) (*kvpb.SetShardMapResponse, error) {
	if err := shardmap.Validate(req.GetMap()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if req.Map.Version != s.m.Version+1 {
		return nil, status.Errorf(codes.FailedPrecondition, "version must be %d", s.m.Version+1)
	}
	s.m = shardmap.Clone(req.Map)
	return &kvpb.SetShardMapResponse{Version: s.m.Version}, nil
}
