package copy

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"

	xctx "github.com/clyso/chorus/pkg/ctx"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
)

const expectedGeneration int64 = 11

func TestApplyStandardHeaders(t *testing.T) {
	expires := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	stat := minio.ObjectInfo{
		Metadata: http.Header{
			"Cache-Control":       {"max-age=3600"},
			"Content-Encoding":    {"gzip"},
			"Content-Disposition": {`attachment; filename="h.bin"`},
			"Content-Language":    {"en-US"},
		},
		Expires: expires,
	}

	var opts minio.PutObjectOptions
	applyStandardHeaders(&opts, stat)
	require.Equal(t, "max-age=3600", opts.CacheControl)
	require.Equal(t, "gzip", opts.ContentEncoding)
	require.Equal(t, `attachment; filename="h.bin"`, opts.ContentDisposition)
	require.Equal(t, "en-US", opts.ContentLanguage)
	require.True(t, opts.Expires.Equal(expires))

	var none minio.PutObjectOptions
	applyStandardHeaders(&none, minio.ObjectInfo{})
	require.Equal(t, minio.PutObjectOptions{}, none)
}

func TestAuthorizeEncryptedUpload(t *testing.T) {
	r := require.New(t)
	uid := entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy("admin", "from", "archive", "to", "photos"))
	generation := expectedGeneration
	ctx := xctx.SetReplicationGenerations(t.Context(), map[entity.UniversalReplicationID]int64{uid: generation - 1})
	opts := entity.ReplicationEncryption{
		Format:       entity.FormatAuto,
		Decrypt:      true,
		KeyReference: "provider",
	}
	status := entity.ReplicationStatus{
		Encryption: new(opts),
		CreatedAt:  entity.TimeNow(),
	}
	var statusErr error
	service := S3CopySvc{
		replicationStatus: func(_ context.Context, id entity.UniversalReplicationID) (int64, entity.ReplicationStatus, error) {
			r.Equal(uid, id)
			return generation, status, statusErr
		},
	}

	attempt := Options{
		Encryption: &Encryption{Options: opts},
		Generation: expectedGeneration,
	}
	r.NoError(attempt.CheckReplication(ctx, uid, service.replicationStatus))
	status.Mode = entity.ModeRestore
	r.ErrorIs(attempt.CheckReplication(ctx, uid, service.replicationStatus), dom.ErrPolicy)
	status.Mode = entity.ModeMigration
	generation++
	r.Error(attempt.CheckReplication(ctx, uid, service.replicationStatus))
	generation--
	statusErr = dom.ErrNotFound
	err := attempt.CheckReplication(ctx, uid, service.replicationStatus)
	r.Error(err)
	r.NotErrorIs(err, dom.ErrNotFound, "only a missing source object may be skipped")
	statusErr = nil
	status.ArchivedAt = new(entity.TimeNow())
	r.Error(attempt.CheckReplication(ctx, uid, service.replicationStatus))
	status.ArchivedAt = nil
	status.Encryption.KeyReference = "other"
	r.Error(attempt.CheckReplication(ctx, uid, service.replicationStatus))
	status.Encryption = new(opts)
	status.Encryption.Decrypt = false
	r.Error(attempt.CheckReplication(ctx, uid, service.replicationStatus))
	status.Encryption = nil
	r.Error(attempt.CheckReplication(ctx, uid, service.replicationStatus))
	status = entity.ReplicationStatus{}
	r.Error(attempt.CheckReplication(ctx, uid, service.replicationStatus))
}
