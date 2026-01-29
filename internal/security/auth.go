package security

import (
	"context"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// AuthConfig holds authentication configuration.
type AuthConfig struct {
	Token string
}

// UnaryAuthInterceptor returns a gRPC interceptor for token authentication.
func UnaryAuthInterceptor(config AuthConfig) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		if config.Token == "" {
			return handler(ctx, req)
		}

		if err := authorize(ctx, config.Token); err != nil {
			return nil, err
		}

		return handler(ctx, req)
	}
}

func authorize(ctx context.Context, validToken string) error {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return status.Errorf(codes.Unauthenticated, "metadata is not provided")
	}

	values := md["authorization"]
	if len(values) == 0 {
		return status.Errorf(codes.Unauthenticated, "authorization token is not provided")
	}

	accessToken := values[0]
	if strings.HasPrefix(accessToken, "Bearer ") {
		accessToken = strings.TrimPrefix(accessToken, "Bearer ")
	}

	if accessToken != validToken {
		return status.Errorf(codes.Unauthenticated, "access token is invalid")
	}

	return nil
}
