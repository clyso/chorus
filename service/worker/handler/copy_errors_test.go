package handler

import (
	"errors"
	"fmt"
	"net/http"
	"testing"

	mclient "github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"
)

func TestIsNonRetryableCopyErr(t *testing.T) {
	s3Err := func(status int, code string) error {
		return fmt.Errorf("unable to upload object: %w", mclient.ErrorResponse{StatusCode: status, Code: code})
	}
	cases := []struct {
		err  error
		name string
		want bool
	}{
		{name: "metadata too large", err: s3Err(http.StatusBadRequest, "MetadataTooLarge"), want: true},
		{name: "entity too large", err: s3Err(http.StatusBadRequest, "EntityTooLarge"), want: true},
		{name: "key too long", err: s3Err(http.StatusBadRequest, "KeyTooLongError"), want: true},
		{name: "nil", err: nil},
		{name: "not an S3 error", err: errors.New("connection reset")},
		{name: "invalid argument", err: s3Err(http.StatusBadRequest, "InvalidArgument")},
		{name: "head response without body", err: s3Err(http.StatusBadRequest, "400 Bad Request")},
		{name: "wrong region", err: s3Err(http.StatusBadRequest, "AuthorizationHeaderMalformed")},
		{name: "bad digest", err: s3Err(http.StatusBadRequest, "BadDigest")},
		{name: "incomplete body", err: s3Err(http.StatusBadRequest, "IncompleteBody")},
		{name: "source changed during copy", err: s3Err(http.StatusPreconditionFailed, "PreconditionFailed")},
		{name: "access denied", err: s3Err(http.StatusForbidden, "AccessDenied")},
		{name: "slow down", err: s3Err(http.StatusServiceUnavailable, "SlowDown")},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, c.want, isNonRetryableCopyErr(c.err))
		})
	}
}
