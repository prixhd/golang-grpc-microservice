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

// ---- Biz: бизнес-логика, ничего не делает ----
func (s *Service) Check(ctx context.Context, n *Nothing) (*Nothing, error) { return &Nothing{}, nil }
func (s *Service) Add(ctx context.Context, n *Nothing) (*Nothing, error)   { return &Nothing{}, nil }
func (s *Service) Test(ctx context.Context, n *Nothing) (*Nothing, error)  { return &Nothing{}, nil }

// ---- Admin: пока заглушки, реализуем на следующих этапах ----
// Logging подписывает клиента на поток событий и шлёт ему каждый Event,
// пока клиент не отключится (или сервер не остановится).
func (s *Service) Logging(_ *Nothing, stream Admin_LoggingServer) error {
	ch := make(chan *Event, 100)

	// Подписка: с этого момента notify() начнёт класть события в ch.
	s.mu.Lock()
	s.logSubs[ch] = struct{}{}
	s.mu.Unlock()

	// Отписка при выходе: после delete notify() уже не увидит ch.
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
				return status.Error(codes.Unavailable, "send error")
			}
		case <-stream.Context().Done():
			return nil
		}
	}
}

func (s *Service) Statistics(in *StatInterval, stream Admin_StatisticsServer) error {
	return nil
}

// ---- ACL ----

// methodAllowed отвечает на вопрос: есть ли method среди разрешённых?
// allowed — список из ACL для конкретного consumer, например
// ["/main.Biz/Check", "/main.Biz/Add"] или ["/main.Biz/*"].
// method — полное имя вызываемого метода, например "/main.Biz/Test".
func methodAllowed(allowed []string, method string) bool {
	for _, value := range allowed {
		if (strings.HasSuffix(value, "*") && strings.HasPrefix(method, strings.TrimSuffix(value, "*"))) || value == method {
			return true
		}
	}
	return false
}

// authorize достаёт consumer из metadata и проверяет его права по ACL.
// Возвращает имя consumer, если доступ разрешён.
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

// ---- рассылка событий подписчикам Logging и Statistics ----

func (s *Service) notify(ctx context.Context, consumer, method string) {
	host := ""
	if p, ok := peer.FromContext(ctx); ok {
		host = p.Addr.String() // адрес КЛИЕНТА, например 127.0.0.1:54321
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
		default: // медленный подписчик не должен тормозить весь сервис
		}
	}
	for sub := range s.statSubs {
		sub.mu.Lock()
		sub.byMethod[method]++
		sub.byConsumer[consumer]++
		sub.mu.Unlock()
	}
}

// ---- интерсепторы ----

// unaryInterceptor — для обычных вызовов (Biz: Check/Add/Test).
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

// streamInterceptor — для потоковых вызовов (Admin: Logging/Statistics).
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
		server.Stop() // закрывает listener и освобождает порт
	}()

	return nil
}
