package proto

import (
	context "context"
	grpc "google.golang.org/grpc"
	codes "google.golang.org/grpc/codes"
	status "google.golang.org/grpc/status"
)

const _ = grpc.SupportPackageIsVersion9

const (
	RedDb_Health_FullMethodName    = "/reddb.v1.RedDb/Health"
	RedDb_Query_FullMethodName     = "/reddb.v1.RedDb/Query"
	RedDb_Ask_FullMethodName       = "/reddb.v1.RedDb/Ask"
	RedDb_AskStream_FullMethodName = "/reddb.v1.RedDb/AskStream"
)

type RedDbClient interface {
	Health(ctx context.Context, in *Empty, opts ...grpc.CallOption) (*HealthReply, error)
	Query(ctx context.Context, in *QueryRequest, opts ...grpc.CallOption) (*QueryReply, error)
	Ask(ctx context.Context, in *AskRequest, opts ...grpc.CallOption) (*AskReply, error)
	AskStream(ctx context.Context, in *AskRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[AskStreamEvent], error)
}

type redDbClient struct {
	cc grpc.ClientConnInterface
}

func NewRedDbClient(cc grpc.ClientConnInterface) RedDbClient {
	return &redDbClient{cc}
}

func (c *redDbClient) Health(ctx context.Context, in *Empty, opts ...grpc.CallOption) (*HealthReply, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(HealthReply)
	err := c.cc.Invoke(ctx, RedDb_Health_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *redDbClient) Query(ctx context.Context, in *QueryRequest, opts ...grpc.CallOption) (*QueryReply, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(QueryReply)
	err := c.cc.Invoke(ctx, RedDb_Query_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *redDbClient) Ask(ctx context.Context, in *AskRequest, opts ...grpc.CallOption) (*AskReply, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(AskReply)
	err := c.cc.Invoke(ctx, RedDb_Ask_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *redDbClient) AskStream(ctx context.Context, in *AskRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[AskStreamEvent], error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	stream, err := c.cc.NewStream(ctx, &RedDb_ServiceDesc.Streams[0], RedDb_AskStream_FullMethodName, cOpts...)
	if err != nil {
		return nil, err
	}
	x := &grpc.GenericClientStream[AskRequest, AskStreamEvent]{ClientStream: stream}
	if err := x.ClientStream.SendMsg(in); err != nil {
		return nil, err
	}
	if err := x.ClientStream.CloseSend(); err != nil {
		return nil, err
	}
	return x, nil
}

type RedDb_AskStreamClient = grpc.ServerStreamingClient[AskStreamEvent]

type RedDbServer interface {
	Health(context.Context, *Empty) (*HealthReply, error)
	Query(context.Context, *QueryRequest) (*QueryReply, error)
	Ask(context.Context, *AskRequest) (*AskReply, error)
	AskStream(*AskRequest, grpc.ServerStreamingServer[AskStreamEvent]) error
	mustEmbedUnimplementedRedDbServer()
}

type UnimplementedRedDbServer struct{}

func (UnimplementedRedDbServer) Health(context.Context, *Empty) (*HealthReply, error) {
	return nil, status.Errorf(codes.Unimplemented, "method Health not implemented")
}
func (UnimplementedRedDbServer) Query(context.Context, *QueryRequest) (*QueryReply, error) {
	return nil, status.Errorf(codes.Unimplemented, "method Query not implemented")
}
func (UnimplementedRedDbServer) Ask(context.Context, *AskRequest) (*AskReply, error) {
	return nil, status.Errorf(codes.Unimplemented, "method Ask not implemented")
}
func (UnimplementedRedDbServer) AskStream(*AskRequest, grpc.ServerStreamingServer[AskStreamEvent]) error {
	return status.Errorf(codes.Unimplemented, "method AskStream not implemented")
}
func (UnimplementedRedDbServer) mustEmbedUnimplementedRedDbServer() {}
func (UnimplementedRedDbServer) testEmbeddedByValue()               {}

type UnsafeRedDbServer interface {
	mustEmbedUnimplementedRedDbServer()
}

func RegisterRedDbServer(s grpc.ServiceRegistrar, srv RedDbServer) {
	if t, ok := srv.(interface{ testEmbeddedByValue() }); ok {
		t.testEmbeddedByValue()
	}
	s.RegisterService(&RedDb_ServiceDesc, srv)
}

func _RedDb_Health_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(Empty)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RedDbServer).Health(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: RedDb_Health_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RedDbServer).Health(ctx, req.(*Empty))
	}
	return interceptor(ctx, in, info, handler)
}

func _RedDb_Query_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(QueryRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RedDbServer).Query(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: RedDb_Query_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RedDbServer).Query(ctx, req.(*QueryRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _RedDb_Ask_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(AskRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RedDbServer).Ask(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: RedDb_Ask_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RedDbServer).Ask(ctx, req.(*AskRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _RedDb_AskStream_Handler(srv interface{}, stream grpc.ServerStream) error {
	m := new(AskRequest)
	if err := stream.RecvMsg(m); err != nil {
		return err
	}
	return srv.(RedDbServer).AskStream(m, &grpc.GenericServerStream[AskRequest, AskStreamEvent]{ServerStream: stream})
}

type RedDb_AskStreamServer = grpc.ServerStreamingServer[AskStreamEvent]

var RedDb_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "reddb.v1.RedDb",
	HandlerType: (*RedDbServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "Health",
			Handler:    _RedDb_Health_Handler,
		},
		{
			MethodName: "Query",
			Handler:    _RedDb_Query_Handler,
		},
		{
			MethodName: "Ask",
			Handler:    _RedDb_Ask_Handler,
		},
	},
	Streams: []grpc.StreamDesc{
		{
			StreamName:    "AskStream",
			Handler:       _RedDb_AskStream_Handler,
			ServerStreams: true,
		},
	},
	Metadata: "grpcx/proto/reddb.proto",
}
