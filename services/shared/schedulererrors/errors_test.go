package schedulererrors

import (
	"errors"
	"fmt"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNoNodesKeepsCodeAndMessage(t *testing.T) {
	err := NoNodes("no nodes available")
	if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "no nodes available" {
		t.Fatalf("NoNodes() = %v; want Unavailable with the given message", err)
	}
	if !IsNoNodes(err) {
		t.Fatalf("IsNoNodes(%v) = false; want true", err)
	}
	if wrapped := fmt.Errorf("schedule: %w", err); !IsNoNodes(wrapped) {
		t.Fatalf("IsNoNodes(%v) = false for a wrapped error; want true", wrapped)
	}
}

func TestIsNoNodesRejectsOtherErrors(t *testing.T) {
	for name, err := range map[string]error{
		"nil":                            nil,
		"not a gRPC status":              errors.New("no nodes available"),
		"same code and message":          status.Error(codes.Unavailable, "no nodes available"),
		"standby replica":                status.Error(codes.Unavailable, "not the leader"),
		"scheduler cannot be reached":    status.Error(codes.Unavailable, "connection error: desc = \"transport: Error while dialing: dial tcp 10.0.0.1:9090: connect: connection refused\""),
		"scheduler call ran out of time": status.Error(codes.DeadlineExceeded, "context deadline exceeded"),
	} {
		if IsNoNodes(err) {
			t.Errorf("%s: IsNoNodes(%v) = true; want false", name, err)
		}
	}
}
