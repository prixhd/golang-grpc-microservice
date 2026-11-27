package main

import (
	"context"
	"encoding/json"
	"net"
	sync "sync"

	grpc "google.golang.org/grpc"
)

type statSub struct {
	mu         sync.Mutex
	byMethod   map[string]uint64
	byConsumer map[string]uint64
}

type Service struct {
	UnimplementedAdminServer
	UnimplementedBizServer

	acl      map[string][]string
	mu       sync.Mutex
	logSubs  map[chan *Event]struct{}
	statSubs map[*statSub]struct{}
}

// ---- Biz: бизнес-логика, ничего не делает ----
func (s *Service) Check(ctx context.Context, n *Nothing) (*Nothing, error) { return &Nothing{}, nil }
func (s *Service) Add(ctx context.Context, n *Nothing) (*Nothing, error)   { return &Nothing{}, nil }
func (s *Service) Test(ctx context.Context, n *Nothing) (*Nothing, error)  { return &Nothing{}, nil }

// ---- Admin: пока заглушки, реализуем на следующих этапах ----
func (s *Service) Logging(n *Nothing, stream Admin_LoggingServer) error { return nil }
func (s *Service) Statistics(in *StatInterval, stream Admin_StatisticsServer) error {
	return nil
}

func StartMyMicroservice(ctx context.Context, addr string, aclData string) error {
	acl := map[string][]string{}
	if err := json.Unmarshal([]byte(aclData), &acl); err != nil {
		return err
	}

	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}

	svc := &Service{
		acl:      acl,
		logSubs:  make(map[chan *Event]struct{}),
		statSubs: make(map[*statSub]struct{}),
	}

	server := grpc.NewServer()
	RegisterAdminServer(server, svc)
	RegisterBizServer(server, svc)

	go server.Serve(lis)

	go func() {
		<-ctx.Done()
		server.Stop() // закрывает listener и освобождает порт
	}()

	return nil
}
