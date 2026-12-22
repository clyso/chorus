/*
 * Copyright © 2023 Clyso GmbH
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package api

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Connect creates a client for the chorus management REST API.
// Address must be a full URL including http:// or https:// scheme,
// e.g. http://localhost:9671.
func Connect(_ context.Context, address string, insecureSkipTLSVerify bool) (*Conn, error) {
	u, err := url.Parse(address)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
		msg := fmt.Sprintf("address %q must be a full URL of chorus management REST api with http:// or https:// scheme, e.g. %q", address, "http://localhost:9671")
		if strings.HasSuffix(strings.TrimRight(address, "/"), ":9670") {
			msg += " (note: REST api port 9671, not gRPC port 9670)"
		}
		return nil, errors.New(msg)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("address %q must contain a host, e.g. %q", address, "http://localhost:9671")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if insecureSkipTLSVerify {
		if u.Scheme == "http" {
			fmt.Fprintln(os.Stderr, "Warning: --insecure has no effect for an http:// address")
		}
		transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} //nolint:gosec // explicit user opt-in via --insecure flag
	}
	return &Conn{
		httpClient: &http.Client{Transport: transport},
		baseURL:    u,
	}, nil
}

func PrintGrpcError(err error) {
	if err == nil {
		return
	}
	msg := ErrorMessage(err)
	if st, ok := status.FromError(err); ok {
		if hint := errorHint(st.Code(), st.Message()); hint != "" {
			msg += "\nHint: " + hint
		}
	}
	Fatal(msg)
}

func Fatal(msg string) {
	fmt.Fprintln(os.Stderr, "Error: "+msg)
	os.Exit(1)
}

func Fatalf(format string, a ...any) {
	Fatal(fmt.Sprintf(format, a...))
}

func ErrorMessage(err error) string {
	var se interface{ GRPCStatus() *status.Status }
	if !errors.As(err, &se) {
		return err.Error()
	}
	st := se.GRPCStatus()
	prefix := strings.TrimSuffix(err.Error(), st.Err().Error())

	msg := st.Message()
	var requestID string
	for _, detail := range st.Details() {
		switch d := detail.(type) {
		case *errdetails.RequestInfo:
			requestID = d.RequestId
		case *errdetails.ErrorInfo:
			// Older servers send the reason only here, not in the status message.
			if d.Reason != "" && !strings.Contains(msg, d.Reason) {
				msg += ": " + d.Reason
			}
		case *errdetails.RetryInfo:
			if d.RetryDelay != nil {
				msg += fmt.Sprintf(" (retry in %s)", d.RetryDelay.AsDuration())
			}
		default:
		}
	}
	msg = stripSentinels(msg)
	if msg == "" {
		msg = st.Code().String()
	}
	if requestID != "" && (st.Code() == codes.Internal || st.Code() == codes.Unknown) {
		msg += fmt.Sprintf(" (see trace_id=%s in the worker log)", requestID)
	}
	return prefix + msg
}

// sentinels are the error names the server prefixes to the reason, e.g. "InvalidArg: user is required".
var sentinels = map[string]bool{"InvalidArg": true, "NotFound": true, "AlreadyExists": true, "NotImplemented": true, "InvalidStorageConfig": true}

// stripSentinels turns "unable to add: NotFound: bucket b not found" into
// "unable to add: bucket b not found". A sentinel inside other text is kept.
func stripSentinels(msg string) string {
	segments := strings.Split(msg, ": ")
	kept := segments[:0]
	for i, segment := range segments {
		if sentinels[segment] && i < len(segments)-1 {
			continue
		}
		kept = append(kept, segment)
	}
	return strings.Join(kept, ": ")
}

var errorHints = []struct {
	code    codes.Code
	message string
	hint    string
}{
	{codes.FailedPrecondition, "RoutingBlockedError",
		"requests to this user or bucket are blocked by a running replication switch or a routing block, or the bucket is the destination of another replication; check `chorctl repl`, `chorctl repl switch` and `chorctl route`"},
	{codes.InvalidArgument, "because it is different from routing",
		"a replication must start from the storage that the requests are routed to; check `chorctl route`, or change the routing first"},
	{codes.InvalidArgument, "when there are existing bucket replications",
		"delete the bucket replications of this user first; list them with `chorctl repl`"},
	{codes.InvalidArgument, "should have a single destination",
		"a switch needs exactly one replication from this source; delete the others first, list them with `chorctl repl`"},
	{codes.InvalidArgument, "has custom destination bucket name",
		"a switch needs the same bucket name on both storages"},
	{codes.InvalidArgument, "cannot create downtime switch: init replication is not done",
		"wait for the initial replication to finish (resume the replication if it is paused), or use --start-on-init-done to start the switch when it is done"},
	{codes.InvalidArgument, "cannot create zero-downtime switch: init replication is not done",
		"wait for the initial replication to finish; resume the replication if it is paused"},
	{codes.InvalidArgument, "cannot create zero-downtime switch: replication is paused",
		"resume the replication first with `chorctl repl resume`"},
	{codes.InvalidArgument, "replication has a schedule, remove it first",
		"remove the schedule with `chorctl repl update --unset schedule`"},
	{codes.InvalidArgument, "cannot set schedule: replication has a switch",
		"delete the switch with `chorctl repl switch delete`"},
}

func errorHint(code codes.Code, message string) string {
	for _, h := range errorHints {
		if code == h.code && strings.Contains(message, h.message) {
			return h.hint
		}
	}
	return ""
}
