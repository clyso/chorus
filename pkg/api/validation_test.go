package api

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/swift"
	"github.com/clyso/chorus/pkg/testutil"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

const (
	apiEncryptionKey = "example-only-key-32-bytes-long!!"
	apiSchedule      = "0 1 * * *"
)

func TestValidateSwitchDowntimeOpts(t *testing.T) {
	tests := []struct {
		name    string
		input   *pb.SwitchDowntimeOpts
		wantErr string
	}{
		{
			name:    "nil input",
			input:   nil,
			wantErr: "",
		},
		{
			name: "valid empty config",
			input: &pb.SwitchDowntimeOpts{
				StartOnInitDone: false,
			},
			wantErr: "",
		},
		{
			name: "both cron and start_at set",
			input: &pb.SwitchDowntimeOpts{
				Cron:    stringPtr("0 * * * *"),
				StartAt: timestamppb.New(time.Now().Add(time.Hour)),
			},
			wantErr: "either cron or start_at can be set, but not both",
		},
		{
			name: "invalid cron expression",
			input: &pb.SwitchDowntimeOpts{
				Cron: stringPtr("invalid cron"),
			},
			wantErr: `invalid cron expression "invalid cron"`,
		},
		{
			name: "valid cron expression",
			input: &pb.SwitchDowntimeOpts{
				Cron: stringPtr("0 0 * * *"), // daily at midnight
			},
			wantErr: "",
		},
		{
			name: "start_at in past",
			input: &pb.SwitchDowntimeOpts{
				StartAt: timestamppb.New(time.Now().Add(-time.Hour)),
			},
			wantErr: "start_at is in the past according to server time",
		},
		{
			name: "start_at in future",
			input: &pb.SwitchDowntimeOpts{
				StartAt: timestamppb.New(time.Now().Add(time.Hour)),
			},
			wantErr: "",
		},
		{
			name: "complete valid config",
			input: &pb.SwitchDowntimeOpts{
				StartOnInitDone: true,
				Cron:            stringPtr("0 0 * * *"),
				MaxDuration:     durationpb.New(time.Hour),
				MaxEventLag:     uint32Ptr(1000),
			},
			wantErr: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateSwitchDonwtimeOpts(tt.input)
			if tt.wantErr == "" {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
			}
		})
	}
}

func TestValidateReplicationOpts(t *testing.T) {
	r := require.New(t)
	r.NoError(validateReplicationOpts(nil))
	r.NoError(validateReplicationOpts(&pb.ReplicationOpts{}))
	r.NoError(validateReplicationOpts(&pb.ReplicationOpts{Schedule: new("0 1 * * *")}))
	for _, schedule := range []string{"", "invalid", "0 25 * * *"} {
		err := validateReplicationOpts(&pb.ReplicationOpts{Schedule: &schedule})
		r.ErrorIs(err, dom.ErrInvalidArg, "schedule %q", schedule)
	}
}

func TestValidateSSE(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	features.Set(&features.Config{SSE: dom.SSEModeAlways})
	t.Cleanup(func() { features.Set(nil) })
	creds, err := objstore.NewCredsSvc(ctx, &objstore.Config{
		Main: "s3-one",
		Storages: map[string]objstore.Storage{
			"s3-one":    {CommonConfig: objstore.CommonConfig{Type: dom.S3}, S3: &s3.Storage{}},
			"s3-two":    {CommonConfig: objstore.CommonConfig{Type: dom.S3}, S3: &s3.Storage{}},
			"swift-one": {CommonConfig: objstore.CommonConfig{Type: dom.Swift}, Swift: &swift.Storage{}},
			"swift-two": {CommonConfig: objstore.CommonConfig{Type: dom.Swift}, Swift: &swift.Storage{}},
		},
	}, testutil.SetupRedis(t))
	r.NoError(err)
	h := policyHandlers{credsSvc: creds}
	s3ID := entity.UniversalFromUserReplication(entity.NewUserReplicationPolicy("user", "s3-one", "s3-two"))
	swiftID := entity.UniversalFromUserReplication(entity.NewUserReplicationPolicy("user", "swift-one", "swift-two"))
	none, always := pb.SSEMode_SSE_MODE_NONE.Enum(), pb.SSEMode_SSE_MODE_ALWAYS.Enum()
	copySource, unknown := pb.SSEMode_SSE_MODE_COPY.Enum(), pb.SSEMode(99).Enum()

	for _, tt := range []struct {
		name  string
		id    entity.UniversalReplicationID
		valid []*pb.SSEMode
		wrong []*pb.SSEMode
	}{
		{name: "s3", id: s3ID, valid: []*pb.SSEMode{nil, none, copySource, always}, wrong: []*pb.SSEMode{unknown}},
		{name: "swift", id: swiftID, valid: []*pb.SSEMode{nil, none}, wrong: []*pb.SSEMode{copySource, always, unknown}},
	} {
		for _, mode := range tt.valid {
			opts, err := h.prepareReplicationOptions(ctx, tt.id, entity.ModeMigration, &pb.ReplicationOpts{Sse: mode})
			r.NoError(err, "%s %v", tt.name, mode)
			r.Equal(mode, sseModeToPb(opts.SSE), "%s %v", tt.name, mode)
		}
		for _, mode := range tt.wrong {
			in := &pb.ReplicationOpts{Sse: mode}
			_, err := h.prepareReplicationOptions(ctx, tt.id, entity.ModeMigration, in)
			r.ErrorIs(err, dom.ErrInvalidArg, "add %s %v", tt.name, mode)
			_, err = h.UpdateReplicationOptions(ctx, &pb.UpdateReplicationOptionsRequest{Id: replicationIDToPb(tt.id), Opts: in})
			r.ErrorIs(err, dom.ErrInvalidArg, "update %s %v", tt.name, mode)
		}
	}
}

func TestReplicationEncryptionOptions(t *testing.T) {
	r := require.New(t)
	features.Set(&features.Config{Versioning: true})
	t.Cleanup(func() { features.Set(nil) })
	id := entity.UniversalFromUserReplication(entity.NewUserReplicationPolicy("owner", "source", "target"))
	ctx := t.Context()
	encrypt := pb.EncryptionMode_ENCRYPTION_MODE_ENCRYPT.Enum()
	decrypt := pb.EncryptionMode_ENCRYPTION_MODE_DECRYPT.Enum()
	key := new(apiEncryptionKey)
	in := &pb.ReplicationOpts{
		Versioning:     new(false),
		Schedule:       new(apiSchedule),
		EncryptionMode: encrypt,
		KeyMaterial:    key,
	}
	var h policyHandlers
	_, err := h.prepareReplicationOptions(ctx, id, entity.ModeMigration, in)
	r.ErrorIs(err, dom.ErrInternal, "missing key preparation callback")

	calls := 0
	h.prepareEncryption = func(_ context.Context, got entity.UniversalReplicationID, _ entity.ReplicationMode, settings *entity.ReplicationEncryption, material string) error {
		calls++
		r.Equal(id, got)
		r.Equal(apiEncryptionKey, material)
		settings.Sealed = "sealed"
		return nil
	}
	plain, err := h.prepareReplicationOptions(ctx, id, entity.ModeMigration, nil)
	r.NoError(err)
	r.Nil(plain.Encryption)

	for name, invalid := range map[string]*pb.ReplicationOpts{
		"key without mode":          {KeyMaterial: key},
		"key kind without mode":     {KeyKind: pb.KeyKind_KEY_KIND_RAW.Enum()},
		"cipher without mode":       {Cipher: new(string(entity.DefaultCipher))},
		"name setting without mode": {ObfuscateNames: new(false)},
		"mode without key":          {EncryptionMode: encrypt},
		"empty decryption key": {
			EncryptionMode: decrypt,
			KeyMaterial:    new(""),
		},
		"key with encryption disabled": {
			EncryptionMode: pb.EncryptionMode_ENCRYPTION_MODE_NONE.Enum(),
			KeyMaterial:    key,
		},
		"unknown encryption mode": {
			EncryptionMode: pb.EncryptionMode(99).Enum(),
			KeyMaterial:    key,
		},
		"unknown key kind": {
			EncryptionMode: encrypt,
			KeyMaterial:    key,
			KeyKind:        pb.KeyKind(99).Enum(),
		},
		"empty cipher": {
			EncryptionMode: encrypt,
			KeyMaterial:    key,
			Cipher:         new(""),
		},
		"explicit cipher on read": {
			EncryptionMode: decrypt,
			KeyMaterial:    key,
			Cipher:         new(string(entity.DefaultCipher)),
		},
		"name setting on read": {
			EncryptionMode: decrypt,
			KeyMaterial:    key,
			ObfuscateNames: new(false),
		},
	} {
		invalid.Versioning = new(false)
		_, err := h.prepareReplicationOptions(ctx, id, entity.ModeMigration, invalid)
		r.ErrorIs(err, dom.ErrInvalidArg, "add replication with %s", name)
		r.NotContains(err.Error(), apiEncryptionKey, "input %s", name)

		_, err = h.UpdateReplicationOptions(ctx, &pb.UpdateReplicationOptionsRequest{
			Id:   replicationIDToPb(id),
			Opts: invalid,
		})
		r.ErrorIs(err, dom.ErrInvalidArg, "update replication with %s", name)
		r.NotContains(err.Error(), apiEncryptionKey, "input %s", name)
	}

	_, err = h.prepareReplicationOptions(ctx, id, entity.ModeMigration, &pb.ReplicationOpts{
		EncryptionMode: encrypt,
		KeyMaterial:    key,
	})
	r.ErrorIs(err, dom.ErrInvalidArg, "versioning enabled by default")
	for _, rules := range []*pb.ReplicationOpts{
		{
			Versioning: new(false),
			Lifecycle:  new(true),
		},
		{
			Versioning: new(false),
			Policy:     new(true),
		},
	} {
		rules.EncryptionMode = encrypt
		rules.KeyMaterial = key
		rules.ObfuscateNames = new(true)
		_, err := h.prepareReplicationOptions(ctx, id, entity.ModeMigration, rules)
		r.ErrorIs(err, dom.ErrInvalidArg, "bucket rules require visible object names")
	}
	_, err = h.prepareReplicationOptions(ctx, id, entity.ModeBackup, &pb.ReplicationOpts{
		EncryptionMode: decrypt,
		KeyMaterial:    key,
		Versioning:     new(false),
	})
	r.ErrorIs(err, dom.ErrInvalidArg)
	r.Zero(calls, "invalid and plain requests must skip key preparation")

	write, err := h.prepareReplicationOptions(ctx, id, entity.ModeMigration, in)
	r.NoError(err)
	r.Equal(&entity.ReplicationEncryption{
		Format: "chorus-v1",
		Cipher: "aes-256-gcm-hkdf",
		Sealed: "sealed",
	}, write.Encryption)
	r.Equal(in.Schedule, write.Schedule)

	in.KeyKind = pb.KeyKind_KEY_KIND_SEED.Enum()
	in.Cipher = new("xchacha20-poly1305")
	in.ObfuscateNames = new(true)
	hidden, err := h.prepareReplicationOptions(ctx, id, entity.ModeMigration, in)
	r.NoError(err)
	r.True(hidden.Encryption.DeriveKey)
	r.True(hidden.Encryption.ObfuscateNames)
	r.Equal(*in.Cipher, string(hidden.Encryption.Cipher))

	read, err := h.prepareReplicationOptions(ctx, id, entity.ModeMigration, &pb.ReplicationOpts{
		EncryptionMode: decrypt,
		KeyMaterial:    key,
		KeyKind:        pb.KeyKind_KEY_KIND_TRANSIT.Enum(),
		Versioning:     new(false),
	})
	r.NoError(err)
	r.Equal(&entity.ReplicationEncryption{
		Decrypt: true,
		Transit: true,
		Format:  "auto",
		Sealed:  "sealed",
	}, read.Encryption)

	status := entity.StatusFromOptions(hidden)
	saved := replicationToPb(id, entity.ReplicationStatusExtended{ReplicationStatus: &status})
	saved.Opts.Tagging = new(true)
	r.NoError(validateReplicationOpts(saved.Opts))
	update := pbToReplicationOpts(saved.Opts)
	r.Nil(update.Encryption)
	r.Equal(new(true), update.Tagging)
	r.Equal(in.Schedule, update.Schedule)
	in.Lifecycle = new(true)
	in.Policy = new(true)
	backup, err := h.prepareReplicationOptions(ctx, id, entity.ModeBackup, in)
	r.NoError(err, "backup saves the rules for restore")
	r.Equal(entity.ModeBackup, backup.Mode)
	r.Equal(4, calls)
}

func TestReplicationUploadCleanup(t *testing.T) {
	r := require.New(t)
	id := entity.UniversalFromUserReplication(entity.NewUserReplicationPolicy("owner", "source", "target"))
	failed := entity.ReplicationStatusExtended{ReplicationStatus: &entity.ReplicationStatus{InitObjFailed: 1}}
	r.NotNil(prepareUploadCleanup(id, failed))

	failed.Encryption = &entity.ReplicationEncryption{}
	r.Nil(prepareUploadCleanup(id, failed))
	failed.Encryption.Decrypt = true
	r.Nil(prepareUploadCleanup(id, failed))
}

// Helper functions to create pointers
func stringPtr(s string) *string {
	return &s
}

func uint32Ptr(n uint32) *uint32 {
	return &n
}
