// Package schedulererrors holds the scheduler errors that a caller must tell
// apart from other errors with the same gRPC code.
package schedulererrors

import (
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// errorDomain and reasonNoNodes fill the google.rpc.ErrorInfo detail of a
// NoNodes error. The domain is the scheduler's gRPC service name, so the
// reason cannot be confused with one that a proxy between the gateway and the
// scheduler attaches.
const (
	errorDomain   = "scheduler.v1.Scheduler"
	reasonNoNodes = "NO_NODES_AVAILABLE"
)

// NoNodes returns the error of a Schedule call that found no node for the
// request. message says why, for people who read it in logs and responses.
//
// The code is Unavailable, which a caller also gets when the scheduler gave no
// decision: a standby answers "not the leader" with it, and the gRPC client
// reports a scheduler that it cannot reach with it. The two need different
// reactions. A cluster without room needs more nodes or fewer sandboxes, and a
// scheduler that gave no decision is an outage. The error therefore carries an
// ErrorInfo detail, so that IsNoNodes can tell them apart without reading the
// message. Callers that do not look at details see the same code and message
// as before.
func NoNodes(message string) error {
	plain := status.New(codes.Unavailable, message)
	detailed, err := plain.WithDetails(&errdetails.ErrorInfo{
		Reason: reasonNoNodes,
		Domain: errorDomain,
	})
	if err != nil {
		// WithDetails fails only if the detail cannot be marshaled. Keep the
		// code and the message, which every caller understands.
		return plain.Err()
	}
	return detailed.Err()
}

// IsNoNodes reports whether err is a NoNodes error, returned directly or
// received from the scheduler over gRPC.
func IsNoNodes(err error) bool {
	for _, detail := range status.Convert(err).Details() {
		info, ok := detail.(*errdetails.ErrorInfo)
		if ok && info.GetDomain() == errorDomain && info.GetReason() == reasonNoNodes {
			return true
		}
	}
	return false
}
