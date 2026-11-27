package main

import (
	"context"
	"encoding/json"
	"net"
	"strings"
	sync "sync"
	"time"

	grpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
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

func (s *Service) Check(ctx context.Context, n *Nothing) (*Nothing, error) { return &Nothing{}, nil }
func (s *Service) Add(ctx context.Context, n *Nothing) (*Nothing, error)   { return &Nothing{}, nil }
func (s *Service) Test(ctx context.Context, n *Nothing) (*Nothing, error)  { return &Nothing{}, nil }

func (s *Service) Logging(_ *Nothing, stream Admin_LoggingServer) error {
	ch := make(chan *Event, 100)

	s.mu.Lock()
	s.logSubs[ch] = struct{}{}
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		delete(s.logSubs, ch)
		s.mu.Unlock()
	}()

	for {
		select {
		case ev := <-ch:
			err := stream.Send(ev)
			if err != nil {
				return err
			}
		case <-stream.Context().Done():
			return nil
		}
	}
}

func (s *Service) Statistics(in *StatInterval, stream Admin_StatisticsServer) error {
	sub := &statSub{
		byMethod:   make(map[string]uint64),
		byConsumer: make(map[string]uint64),
	}

	s.mu.Lock()
	s.statSubs[sub] = struct{}{}
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		delete(s.statSubs, sub)
		s.mu.Unlock()
	}()

	ticker := time.NewTicker(time.Duration(in.GetIntervalSeconds()) * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			sub.mu.Lock()
			m := sub.byMethod
			c := sub.byConsumer
			sub.byMethod = make(map[string]uint64)
			sub.byConsumer = make(map[string]uint64)
			sub.mu.Unlock()

			err := stream.Send(&Stat{
				Timestamp:  time.Now().Unix(),
				ByMethod:   m,
				ByConsumer: c,
			})
			if err != nil {
				return err
			}
		case <-stream.Context().Done():
			return nil
		}
	}
}

func methodAllowed(allowed []string, method string) bool {
	for _, value := range allowed {
		if (strings.HasSuffix(value, "*") && strings.HasPrefix(method, strings.TrimSuffix(value, "*"))) || value == method {
			return true
		}
	}
	return false
}

func (s *Service) authorize(ctx context.Context, method string) (string, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", status.Error(codes.Unauthenticated, "no metadata")
	}
	vals := md.Get("consumer")
	if len(vals) == 0 {
		return "", status.Error(codes.Unauthenticated, "no consumer in metadata")
	}
	consumer := vals[0]

	allowed, ok := s.acl[consumer]
	if !ok {
		return "", status.Errorf(codes.Unauthenticated, "unknown consumer %q", consumer)
	}
	if !methodAllowed(allowed, method) {
		return "", status.Errorf(codes.Unauthenticated, "consumer %q has no access to %s", consumer, method)
	}
	return consumer, nil
}

func (s *Service) notify(ctx context.Context, consumer, method string) {
	host := ""
	if p, ok := peer.FromContext(ctx); ok {
		host = p.Addr.String()
	}
	ev := &Event{
		Timestamp: time.Now().Unix(),
		Consumer:  consumer,
		Method:    method,
		Host:      host,
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for ch := range s.logSubs {
		select {
		case ch <- ev:
		default:
		}
	}
	for sub := range s.statSubs {
		sub.mu.Lock()
		sub.byMethod[method]++
		sub.byConsumer[consumer]++
		sub.mu.Unlock()
	}
}

func (s *Service) unaryInterceptor(
	ctx context.Context,
	req any,
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (any, error) {
	consumer, err := s.authorize(ctx, info.FullMethod)
	if err != nil {
		return nil, err
	}
	s.notify(ctx, consumer, info.FullMethod)
	return handler(ctx, req)
}

func (s *Service) streamInterceptor(
	srv any,
	ss grpc.ServerStream,
	info *grpc.StreamServerInfo,
	handler grpc.StreamHandler,
) error {
	ctx := ss.Context()
	consumer, err := s.authorize(ctx, info.FullMethod)
	if err != nil {
		return err
	}
	s.notify(ctx, consumer, info.FullMethod)
	return handler(srv, ss)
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

	server := grpc.NewServer(
		grpc.UnaryInterceptor(svc.unaryInterceptor),
		grpc.StreamInterceptor(svc.streamInterceptor),
	)
	RegisterAdminServer(server, svc)
	RegisterBizServer(server, svc)

	go server.Serve(lis)

	go func() {
		<-ctx.Done()
		server.Stop()
	}()

	return nil
}
