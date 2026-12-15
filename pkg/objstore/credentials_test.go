package objstore

import (
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/argon2"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/swift"
	"github.com/clyso/chorus/pkg/testutil"
)

const (
	s3StorageName              = "s3storage"
	swiftStorageName           = "swiftstorage"
	unknownCredentialUser      = "unknownuser"
	unknownCredentialStorage   = "unknownstorage"
	newCredentialUser          = "newuser"
	dynamicCredentialUser      = "dynamicuser"
	credentialS3Source         = "s3storagea"
	credentialS3Destination    = "s3storageb"
	credentialSwiftSource      = "swiftstoragea"
	credentialSwiftDestination = "swiftstorageb"
	refreshReaderAlias         = "reader"
	refreshOverlapWindow       = 200 * time.Millisecond
	legacyUserAlias            = "legacy_user"

	// Pin the old parameters independently of the current key derivation.
	legacyIterations = 3
	legacyMemoryKiB  = 64 * 1024
	legacyKeyBytes   = 32
)

const (
	credentialTestSalt     = "0123456789abcdef"
	legacyMasterPassword   = "superseretlongpassword"
	credentialPollInterval = 100 * time.Millisecond
	credentialSyncTimeout  = 2 * credentialPollInterval
	credentialSyncRetry    = credentialPollInterval / 2
)

func Test_credsSvc_Disabled(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	conf := &Config{
		Main: s3StorageName,
		Storages: map[string]Storage{
			s3StorageName: {
				CommonConfig: CommonConfig{Type: dom.S3},
				S3:           &validS3,
			},
			swiftStorageName: {
				CommonConfig: CommonConfig{Type: dom.Swift},
				Swift:        &validSwift,
			},
		},
		DynamicCredentials: DynamicCredentialsConfig{
			Enabled: false,
		},
	}
	r.False(conf.DynamicCredentials.Enabled)
	s, err := NewCredsSvc(ctx, conf, nil)
	r.NoError(err)

	// HasUser returns from config
	t.Run("HasUser", func(t *testing.T) {
		r := require.New(t)
		err := s.HasUser(s3StorageName, validUser)
		r.NoError(err)
		err = s.HasUser(swiftStorageName, validUser)
		r.NoError(err)

		// unknown storage
		err = s.HasUser(unknownCredentialStorage, validUser)
		r.Error(err)

		// unknown user
		err = s.HasUser(s3StorageName, unknownCredentialUser)
		r.Error(err)
		err = s.HasUser(swiftStorageName, unknownCredentialUser)
		r.Error(err)
	})

	t.Run("GetCreds", func(t *testing.T) {
		r := require.New(t)
		s3Creds, err := s.GetS3Credentials(s3StorageName, validUser)
		r.NoError(err)
		r.NoError(s3Creds.Validate())

		swiftCreds, err := s.GetSwiftCredentials(swiftStorageName, validUser)
		r.NoError(err)
		r.NoError(swiftCreds.Validate())

		// unknown storage
		_, err = s.GetS3Credentials(unknownCredentialStorage, validUser)
		r.Error(err)
		_, err = s.GetSwiftCredentials(unknownCredentialStorage, validUser)
		r.Error(err)

		// unknown user
		_, err = s.GetS3Credentials(s3StorageName, unknownCredentialUser)
		r.Error(err)
		_, err = s.GetSwiftCredentials(swiftStorageName, unknownCredentialUser)
		r.Error(err)
	})

	t.Run("SetCreds", func(t *testing.T) {
		r := require.New(t)
		validS3Creds := s3.CredentialsV4{
			AccessKeyID:     "new_access_key",
			SecretAccessKey: "new_secret_key",
		}
		r.NoError(validS3Creds.Validate())
		err := s.SetS3Credentials(ctx, s3StorageName, validUser, validS3Creds)
		r.Error(err, "cannot update creds when dynamic credentials disabled")

		err = s.SetS3Credentials(ctx, s3StorageName, "new_user", validS3Creds)
		r.Error(err, "cannot add creds when dynamic credentials disabled")
	})

	t.Run("FindS3Credentials", func(t *testing.T) {
		r := require.New(t)
		creds := validS3.Credentials[validUser]

		user, gotCreds, err := s.FindS3Credentials(s3StorageName, creds.AccessKeyID)
		r.NoError(err)
		r.EqualValues(creds, gotCreds)
		r.Equal(validUser, user)

		// unknown access key
		_, _, err = s.FindS3Credentials(s3StorageName, "unknown_access_key")
		r.Error(err)
		// swift storage
		_, _, err = s.FindS3Credentials(swiftStorageName, creds.AccessKeyID)
		r.Error(err)
		// secret key match is not supported
		_, _, err = s.FindS3Credentials(s3StorageName, creds.SecretAccessKey)
		r.Error(err)
	})

	t.Run("GetS3Address", func(t *testing.T) {
		r := require.New(t)
		addr, err := s.GetS3Address(s3StorageName)
		r.NoError(err)
		expectedAddr := validS3.StorageAddress
		r.EqualValues(expectedAddr, addr)

		// unknown storage
		_, err = s.GetS3Address(unknownCredentialStorage)
		r.Error(err)

		//swift storage
		_, err = s.GetS3Address(swiftStorageName)
		r.Error(err)
	})

	t.Run("GetSwiftAddress", func(t *testing.T) {
		r := require.New(t)
		addr, err := s.GetSwiftAddress(swiftStorageName)
		r.NoError(err)
		expectedAddr := validSwift.StorageAddress
		r.EqualValues(expectedAddr, addr)
		// unknown storage
		_, err = s.GetSwiftAddress(unknownCredentialStorage)
		r.Error(err)
		// s3 storage
		_, err = s.GetSwiftAddress(s3StorageName)
		r.Error(err)
	})
}

var (
	dynamicS3Credentials = s3.CredentialsV4{
		AccessKeyID:     "dynamic_access_key",
		SecretAccessKey: "dynamic_secret_key",
	}
	dynamicSwiftCredentials = swift.Credentials{
		Username:   "dynamic_swift_user",
		Password:   "dynamic_swift_password",
		DomainName: "dynamic_domain",
		TenantName: "dynamic_tenant",
	}
)

type credentialEncryptionCase struct {
	name    string
	enabled bool
}

func Test_credsSvc_Enabled(t *testing.T) {
	redisClient := testutil.SetupRedis(t)

	conf := &Config{
		Main: s3StorageName,
		Storages: map[string]Storage{
			s3StorageName: {
				CommonConfig: CommonConfig{Type: dom.S3},
				S3:           &validS3,
			},
			swiftStorageName: {
				CommonConfig: CommonConfig{Type: dom.Swift},
				Swift:        &validSwift,
			},
		},
		DynamicCredentials: DynamicCredentialsConfig{
			Enabled:           true,
			DisableEncryption: false,
			MasterPassword:    legacyMasterPassword,
			PollInterval:      credentialPollInterval,
		},
	}

	for _, tt := range []credentialEncryptionCase{
		{
			name:    "encrypted",
			enabled: true,
		},
		{
			name: "plaintext",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()

			r.NoError(redisClient.FlushAll(ctx).Err())
			conf.DynamicCredentials.DisableEncryption = !tt.enabled

			t.Log("start two replicas with the same inline credentials and Redis hash")
			firstReplica, err := NewCredsSvc(ctx, conf, redisClient)
			r.NoError(err)

			secondReplica, err := NewCredsSvc(ctx, conf, redisClient)
			r.NoError(err)

			replicas := []*credsSvc{
				firstReplica,
				secondReplica,
			}

			for _, svc := range replicas {
				r.NoError(svc.HasUser(s3StorageName, validUser))
				r.NoError(svc.HasUser(swiftStorageName, validUser))

				r.Error(svc.HasUser(s3StorageName, unknownCredentialUser))
				r.Error(svc.HasUser(swiftStorageName, unknownCredentialUser))
				r.Error(svc.HasUser(unknownCredentialStorage, validUser))
			}

			t.Log("reject writes to missing or mismatched storages, inline aliases and invalid pairs")
			r.NoError(dynamicS3Credentials.Validate())
			r.NoError(dynamicSwiftCredentials.Validate())

			for _, svc := range replicas {
				r.Error(svc.SetS3Credentials(ctx, unknownCredentialStorage, newCredentialUser, dynamicS3Credentials))
				r.Error(svc.SetSwiftCredentials(ctx, unknownCredentialStorage, newCredentialUser, dynamicSwiftCredentials))

				r.Error(svc.SetS3Credentials(ctx, swiftStorageName, newCredentialUser, dynamicS3Credentials))
				r.Error(svc.SetSwiftCredentials(ctx, s3StorageName, newCredentialUser, dynamicSwiftCredentials))

				r.Error(svc.SetS3Credentials(ctx, s3StorageName, validUser, dynamicS3Credentials))
				r.Error(svc.SetSwiftCredentials(ctx, swiftStorageName, validUser, dynamicSwiftCredentials))

				r.Error(svc.SetS3Credentials(ctx, s3StorageName, newCredentialUser, s3.CredentialsV4{}))
				r.Error(svc.SetSwiftCredentials(ctx, swiftStorageName, newCredentialUser, swift.Credentials{}))
			}

			t.Log("check that rejected writes left both inline identities intact")
			inlineS3 := UserIdentity{
				Alias:     validUser,
				AccessKey: validS3.Credentials[validUser].AccessKeyID,
			}
			inlineSwift := UserIdentity{
				Alias:     validUser,
				AccessKey: validSwift.Credentials[validUser].Username,
			}

			for _, svc := range replicas {
				requireIdentities(t, svc, s3StorageName, inlineS3)
				requireIdentities(t, svc, swiftStorageName, inlineSwift)

				r.NoError(svc.HasUser(s3StorageName, validUser))
				r.NoError(svc.HasUser(swiftStorageName, validUser))
				r.Error(svc.HasUser(s3StorageName, newCredentialUser))
				r.Error(svc.HasUser(swiftStorageName, newCredentialUser))
			}

			t.Log("add S3 credentials through the first replica")
			newS3Creds := s3.CredentialsV4{
				AccessKeyID:     "new_access_key",
				SecretAccessKey: "new_secret_key",
			}
			r.NoError(firstReplica.SetS3Credentials(ctx, s3StorageName, newCredentialUser, newS3Creds))

			for i, svc := range replicas {
				r.Eventually(func() bool {
					creds, err := svc.GetS3Credentials(s3StorageName, newCredentialUser)
					return err == nil && creds == newS3Creds
				}, credentialSyncTimeout, credentialSyncRetry, "replica %d must see the added S3 pair", i+1)
			}

			t.Log("verify that the new S3 alias is confined to its storage")
			for _, svc := range replicas {
				_, err := svc.GetSwiftCredentials(swiftStorageName, newCredentialUser)
				r.Error(err)

				_, err = svc.GetSwiftCredentials(s3StorageName, newCredentialUser)
				r.Error(err)

				_, err = svc.GetS3Credentials(swiftStorageName, newCredentialUser)
				r.Error(err)

				r.NoError(svc.HasUser(s3StorageName, newCredentialUser))
				r.Error(svc.HasUser(swiftStorageName, newCredentialUser))

				requireIdentities(t, svc, s3StorageName, inlineS3, UserIdentity{
					Alias:     newCredentialUser,
					AccessKey: newS3Creds.AccessKeyID,
				})
				requireIdentities(t, svc, swiftStorageName, inlineSwift)
			}

			t.Log("resolve the configured and dynamic users by their S3 access keys")
			for _, svc := range replicas {
				user, creds, err := svc.FindS3Credentials(s3StorageName, validS3.Credentials[validUser].AccessKeyID)
				r.NoError(err)
				r.Equal(validUser, user)
				r.True(creds == validS3.Credentials[validUser], "access-key lookup must return the inline pair")

				user, creds, err = svc.FindS3Credentials(s3StorageName, newS3Creds.AccessKeyID)
				r.NoError(err)
				r.Equal(newCredentialUser, user)
				r.True(creds == newS3Creds, "access-key lookup must return the added pair")
			}

			_, _, err = firstReplica.FindS3Credentials(s3StorageName, newS3Creds.SecretAccessKey)
			r.Error(err, "a secret must not resolve as an access key")

			_, _, err = firstReplica.FindS3Credentials(swiftStorageName, newS3Creds.AccessKeyID)
			r.Error(err, "the S3 access key must not resolve on the Swift storage")

			t.Log("rotate S3 and add Swift credentials through the second replica")
			updatedS3Creds := s3.CredentialsV4{
				AccessKeyID:     "updated_access_key",
				SecretAccessKey: "updated_secret_key",
			}
			r.NoError(secondReplica.SetS3Credentials(ctx, s3StorageName, newCredentialUser, updatedS3Creds))

			newSwiftCreds := swift.Credentials{
				Username:   "new_swift_user",
				Password:   "new_swift_password",
				DomainName: "new_domain",
				TenantName: "new_tenant",
			}
			r.NoError(secondReplica.SetSwiftCredentials(ctx, swiftStorageName, newCredentialUser, newSwiftCreds))

			for i, svc := range replicas {
				r.Eventually(func() bool {
					creds, err := svc.GetS3Credentials(s3StorageName, newCredentialUser)
					return err == nil && creds == updatedS3Creds
				}, credentialSyncTimeout, credentialSyncRetry, "replica %d must see the rotated S3 pair", i+1)
			}

			for i, svc := range replicas {
				r.Eventually(func() bool {
					creds, err := svc.GetSwiftCredentials(swiftStorageName, newCredentialUser)
					return err == nil && creds == newSwiftCreds
				}, credentialSyncTimeout, credentialSyncRetry, "replica %d must see the added Swift pair", i+1)
			}

			t.Log("check both replicas still serve inline and dynamic credentials")
			for i, svc := range replicas {
				inlineS3Creds, err := svc.GetS3Credentials(s3StorageName, validUser)
				r.NoError(err)
				r.True(inlineS3Creds == validS3.Credentials[validUser], "replica %d lost the inline S3 pair", i+1)

				inlineSwiftCreds, err := svc.GetSwiftCredentials(swiftStorageName, validUser)
				r.NoError(err)
				r.True(inlineSwiftCreds == validSwift.Credentials[validUser], "replica %d lost the inline Swift pair", i+1)

				dynamicS3, err := svc.GetS3Credentials(s3StorageName, newCredentialUser)
				r.NoError(err)
				r.True(dynamicS3 == updatedS3Creds, "replica %d returned the wrong S3 pair", i+1)

				dynamicSwift, err := svc.GetSwiftCredentials(swiftStorageName, newCredentialUser)
				r.NoError(err)
				r.True(dynamicSwift == newSwiftCreds, "replica %d returned the wrong Swift pair", i+1)

				r.NoError(svc.HasUser(s3StorageName, validUser))
				r.NoError(svc.HasUser(swiftStorageName, validUser))
				r.NoError(svc.HasUser(s3StorageName, newCredentialUser))
				r.NoError(svc.HasUser(swiftStorageName, newCredentialUser))

				requireIdentities(t, svc, s3StorageName, inlineS3, UserIdentity{
					Alias:     newCredentialUser,
					AccessKey: updatedS3Creds.AccessKeyID,
				})
				requireIdentities(t, svc, swiftStorageName, inlineSwift, UserIdentity{
					Alias:     newCredentialUser,
					AccessKey: newSwiftCreds.Username,
				})
			}

			t.Log("verify the released S3 and Swift record formats in Redis")
			var key []byte
			if tt.enabled {
				reader := firstReplica.views[s3StorageName].source.reader.(*redisCredentialProvider)
				rawSalt, err := redisClient.HGet(ctx, redisHashKey, redisHFieldSalt).Result()
				r.NoError(err)

				key, err = reader.keyForSalt(ctx, rawSalt)
				r.NoError(err)
				r.NotEmpty(key, "encrypted credentials require a derived key")
			}

			s3Record, err := redisClient.HGet(ctx, redisHashKey, "S3:"+s3StorageName+":"+newCredentialUser).Result()
			r.NoError(err)
			requireRedisRecord(t, s3Record, key, redisS3Record(updatedS3Creds))

			swiftRecord, err := redisClient.HGet(ctx, redisHashKey, "SWIFT:"+swiftStorageName+":"+newCredentialUser).Result()
			r.NoError(err)
			requireRedisRecord(t, swiftRecord, key, redisSwiftRecord(newSwiftCreds))
		})
	}
}

type dynamicCredentialsCase struct {
	name    string
	conf    DynamicCredentialsConfig
	wantErr bool
}

func TestDynamicCredentialsConfig_Validate(t *testing.T) {
	tests := []dynamicCredentialsCase{
		{
			name: "valid encryption enabled",
			conf: DynamicCredentialsConfig{
				Enabled:           true,
				DisableEncryption: false,
				MasterPassword:    "superseretlongpassword",
				PollInterval:      time.Second,
			},
			wantErr: false,
		},
		{
			name: "valid encryption disabled",
			conf: DynamicCredentialsConfig{
				Enabled:           true,
				DisableEncryption: true,
				MasterPassword:    "",
				PollInterval:      time.Second,
			},
			wantErr: false,
		},
		{
			name: "always valid if disabled",
			conf: DynamicCredentialsConfig{
				Enabled:           false,
				DisableEncryption: false,
				MasterPassword:    "",
				PollInterval:      0,
			},
			wantErr: false,
		},
		{
			name: "missing master password",
			conf: DynamicCredentialsConfig{
				Enabled:           true,
				DisableEncryption: false,
				MasterPassword:    "",
				PollInterval:      time.Second,
			},
			wantErr: true,
		},
		{
			name: "too short master password",
			conf: DynamicCredentialsConfig{
				Enabled:           true,
				DisableEncryption: false,
				MasterPassword:    "short",
				PollInterval:      time.Second,
			},
			wantErr: true,
		},
		{
			name: "poll interval not set",
			conf: DynamicCredentialsConfig{
				Enabled:           true,
				DisableEncryption: true,
				MasterPassword:    "validlongpassword",
				PollInterval:      0,
			},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &tt.conf
			if err := c.Validate(); (err != nil) != tt.wantErr {
				t.Errorf("DynamicCredentialsConfig.Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

type replicationCredentialCase struct {
	name          string
	dynamicOn     []string
	replicationID entity.UniversalReplicationID
	wantErr       error
	wantStorage   string
}

func Test_credsSvc_ValidateReplicationID(t *testing.T) {
	redisClient := testutil.SetupRedis(t)

	conf := &Config{
		DynamicCredentials: DynamicCredentialsConfig{
			Enabled:           true,
			DisableEncryption: true,
			MasterPassword:    legacyMasterPassword,
			PollInterval:      credentialPollInterval,
		},
		Main: credentialS3Source,
		Storages: map[string]Storage{
			credentialS3Source: {
				CommonConfig: CommonConfig{Type: dom.S3},
				S3:           &validS3,
			},
			credentialS3Destination: {
				CommonConfig: CommonConfig{Type: dom.S3},
				S3:           &validS3,
			},
			credentialSwiftSource: {
				CommonConfig: CommonConfig{Type: dom.Swift},
				Swift:        &validSwift,
			},
			credentialSwiftDestination: {
				CommonConfig: CommonConfig{Type: dom.Swift},
				Swift:        &validSwift,
			},
		},
	}

	tests := []replicationCredentialCase{
		{
			name: "valid same bucket replication ID",
			replicationID: entity.UniversalFromBucketReplication(entity.BucketReplicationPolicy{
				User:        validUser,
				FromStorage: credentialS3Source,
				FromBucket:  "bucketA",
				ToStorage:   credentialS3Source,
				ToBucket:    "bucketB",
			}),
		},
		{
			name: "valid different bucket replication ID",
			replicationID: entity.UniversalFromBucketReplication(entity.BucketReplicationPolicy{
				User:        validUser,
				FromStorage: credentialSwiftSource,
				FromBucket:  "bucketA",
				ToStorage:   credentialSwiftDestination,
				ToBucket:    "bucketA",
			}),
		},
		{
			name: "valid user replication",
			replicationID: entity.UniversalFromUserReplication(entity.UserReplicationPolicy{
				User:        validUser,
				FromStorage: credentialS3Source,
				ToStorage:   credentialS3Destination,
			}),
		},
		{
			name:      "valid same bucket replication ID with dynamic user",
			dynamicOn: []string{credentialS3Source},
			replicationID: entity.UniversalFromBucketReplication(entity.BucketReplicationPolicy{
				User:        dynamicCredentialUser,
				FromStorage: credentialS3Source,
				FromBucket:  "bucketA",
				ToStorage:   credentialS3Source,
				ToBucket:    "bucketB",
			}),
		},
		{
			name: "valid dynamic user level replication",
			dynamicOn: []string{
				credentialSwiftSource,
				credentialSwiftDestination,
			},
			replicationID: entity.UniversalFromUserReplication(entity.UserReplicationPolicy{
				User:        dynamicCredentialUser,
				FromStorage: credentialSwiftSource,
				ToStorage:   credentialSwiftDestination,
			}),
		},
		{
			// A second source lookup would accept this user even though the destination lacks it.
			name:      "dynamic user missing from destination",
			dynamicOn: []string{credentialS3Source},
			replicationID: entity.UniversalFromUserReplication(entity.UserReplicationPolicy{
				User:        dynamicCredentialUser,
				FromStorage: credentialS3Source,
				ToStorage:   credentialS3Destination,
			}),
			wantErr:     dom.ErrNotFound,
			wantStorage: credentialS3Destination,
		},
		{
			name: "invalid storage type missmatch",
			replicationID: entity.UniversalFromUserReplication(entity.UserReplicationPolicy{
				User:        validUser,
				FromStorage: credentialS3Source,
				ToStorage:   credentialSwiftSource,
			}),
			wantErr:     dom.ErrInvalidArg,
			wantStorage: credentialSwiftSource,
		},
		{
			name: "invalid unknown from storage",
			replicationID: entity.UniversalFromUserReplication(entity.UserReplicationPolicy{
				User:        validUser,
				FromStorage: unknownCredentialStorage,
				ToStorage:   credentialS3Destination,
			}),
			wantErr:     dom.ErrInvalidArg,
			wantStorage: unknownCredentialStorage,
		},
		{
			name: "invalid unknown to storage",
			replicationID: entity.UniversalFromUserReplication(entity.UserReplicationPolicy{
				User:        validUser,
				FromStorage: credentialS3Source,
				ToStorage:   unknownCredentialStorage,
			}),
			wantErr:     dom.ErrInvalidArg,
			wantStorage: unknownCredentialStorage,
		},
		{
			name: "invalid unknown user",
			replicationID: entity.UniversalFromUserReplication(entity.UserReplicationPolicy{
				User:        unknownCredentialUser,
				FromStorage: credentialS3Source,
				ToStorage:   credentialS3Destination,
			}),
			wantErr:     dom.ErrNotFound,
			wantStorage: credentialS3Source,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()

			r.NoError(redisClient.FlushAll(ctx).Err())

			t.Log("start the credential service with inline S3 and Swift users")
			svc, err := NewCredsSvc(ctx, conf, redisClient)
			r.NoError(err)

			for _, storage := range tt.dynamicOn {
				t.Logf("add the dynamic user on storage %q", storage)

				switch conf.Storages[storage].Type {
				case dom.S3:
					r.NoError(svc.SetS3Credentials(ctx, storage, dynamicCredentialUser, dynamicS3Credentials))
				case dom.Swift:
					r.NoError(svc.SetSwiftCredentials(ctx, storage, dynamicCredentialUser, dynamicSwiftCredentials))
				default:
					t.Fatalf("unexpected storage %q for the dynamic user", storage)
				}
			}

			if len(tt.dynamicOn) != 0 {
				waitForReplicationUsers(t, svc, tt.dynamicOn, dynamicCredentialUser)
			}

			t.Log("validate the replication ID against both storage bindings")
			err = svc.ValidateReplicationID(tt.replicationID)
			if tt.wantErr == nil {
				r.NoError(err)
				return
			}

			r.ErrorIs(err, tt.wantErr)
			r.ErrorContains(err, tt.wantStorage)
		})
	}
}

func waitForReplicationUsers(t *testing.T, svc *credsSvc, storages []string, dynamicUser string) {
	t.Helper()
	r := require.New(t)

	t.Log("wait for the dynamic and configured aliases on each populated storage")
	expectedAliases := []string{
		validUser,
		dynamicUser,
	}

	r.EventuallyWithT(func(c *assert.CollectT) {
		check := require.New(c)
		for _, storage := range storages {
			listed, err := svc.ListUserIdentities(storage)
			check.NoError(err, "unable to list users on storage %q", storage)

			aliases := make([]string, 0, len(listed))
			for _, user := range listed {
				aliases = append(aliases, user.Alias)
			}
			check.ElementsMatch(expectedAliases, aliases, "users on storage %q", storage)
		}
	}, credentialSyncTimeout, credentialSyncRetry)
}

func requireIdentities(t *testing.T, svc *credsSvc, storage string, want ...UserIdentity) {
	t.Helper()
	r := require.New(t)

	got, err := svc.ListUserIdentities(storage)
	r.NoError(err)
	r.ElementsMatch(want, got, "identities on storage %q", storage)
}

// Keep the released field names independent of the production credentials.
// A new JSON tag on a storage type must not change both sides of this test.
type redisS3Record struct {
	AccessKeyID     string `json:"AccessKeyID"`
	SecretAccessKey string `json:"SecretAccessKey"`
}

type redisSwiftRecord struct {
	Username   string `json:"Username"`
	Password   string `json:"Password"`
	DomainName string `json:"DomainName"`
	TenantName string `json:"TenantName"`
}

func requireRedisRecord[T redisS3Record | redisSwiftRecord](t *testing.T, value string, key []byte, want T) {
	t.Helper()
	r := require.New(t)

	var got T
	if key != nil {
		r.Error(json.Unmarshal([]byte(value), &got), "the encrypted field must not be readable as JSON")
	}

	raw, err := decryptCredential(value, key)
	r.NoError(err)

	r.True(json.Unmarshal(raw, &got, json.RejectUnknownMembers(true)) == nil, "invalid field names for %T", want)
	r.True(got == want, "unexpected stored values for %T", want)
}

func redisS3JSON(t *testing.T, pair s3.CredentialsV4) string {
	t.Helper()
	r := require.New(t)

	raw, err := json.Marshal(redisS3Record(pair))
	r.NoError(err)
	return string(raw)
}

func TestCredentialsRefreshPublicationOrder(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	redisClient := testutil.SetupRedis(t)

	conf := &Config{
		Main: s3StorageName,
		Storages: map[string]Storage{
			s3StorageName: {
				CommonConfig: CommonConfig{Type: dom.S3},
				S3:           &validS3,
			},
		},
		DynamicCredentials: DynamicCredentialsConfig{
			Enabled:           true,
			DisableEncryption: true,
			PollInterval:      manualRedisPollInterval,
		},
	}

	svc, err := NewCredsSvc(ctx, conf, redisClient)
	r.NoError(err)

	hook := &holdCredentialRefresh{
		captured: make(chan struct{}),
		release:  make(chan struct{}),
	}
	redisClient.AddHook(hook)

	release := sync.OnceFunc(func() { close(hook.release) })
	t.Cleanup(release)

	write := func(version int, pair s3.CredentialsV4) {
		t.Helper()
		field := credsToRedisField(dom.S3, s3StorageName, refreshReaderAlias)
		r.NoError(redisClient.HSet(ctx, redisHashKey,
			redisHFieldVersion, version,
			field, redisS3JSON(t, pair),
		).Err())
	}

	t.Log("hold the first refresh after Redis returns revision one")
	pairV1 := s3.CredentialsV4{
		AccessKeyID:     "v1-id",
		SecretAccessKey: "synthetic-v1",
	}
	write(1, pairV1)

	firstRefresh := make(chan error, 1)
	source := svc.views[s3StorageName].source
	go func() {
		firstRefresh <- source.refresh(ctx)
	}()
	awaitSignal(t, hook.captured)

	t.Log("start another refresh after replacing the pair at revision two")
	pairV2 := s3.CredentialsV4{
		AccessKeyID:     "v2-id",
		SecretAccessKey: "synthetic-v2",
	}
	write(2, pairV2)

	secondRefresh := make(chan error, 1)
	secondStarted := make(chan struct{})
	go func() {
		close(secondStarted)
		secondRefresh <- source.refresh(ctx)
	}()
	awaitSignal(t, secondStarted)

	// The second refresh may finish first or wait for the first refresh to release its lock.
	select {
	case err = <-secondRefresh:
		r.NoError(err)
		release()
	case <-time.After(refreshOverlapWindow):
		release()
		r.NoError(<-secondRefresh)
	}
	r.NoError(<-firstRefresh)

	t.Log("check the alias and access-key index after both refreshes finish")
	got, err := svc.GetS3Credentials(s3StorageName, refreshReaderAlias)
	r.NoError(err)
	r.True(got == pairV2, "an older refresh must not replace the alias")

	gotAlias, got, err := svc.FindS3Credentials(s3StorageName, pairV2.AccessKeyID)
	r.NoError(err)
	r.Equal(refreshReaderAlias, gotAlias)
	r.True(got == pairV2, "the current key must resolve to the latest pair")

	_, _, err = svc.FindS3Credentials(s3StorageName, pairV1.AccessKeyID)
	r.ErrorIs(err, dom.ErrNotFound)
}

type holdCredentialRefresh struct {
	captured chan struct{}
	release  chan struct{}
	held     atomic.Bool
}

func (h *holdCredentialRefresh) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *holdCredentialRefresh) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *holdCredentialRefresh) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if err == nil && cmd.Name() == "hgetall" && h.held.CompareAndSwap(false, true) {
			close(h.captured)
			select {
			case <-h.release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return err
	}
}

func Test_getOrCreateSalt(t *testing.T) {
	redisClient := testutil.SetupRedis(t)

	t.Run("new deployment stores fixed parallelism", func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()

		r.NoError(redisClient.FlushAll(ctx).Err())

		t.Log("initialize an empty hash and inspect the stored salt and parallelism")
		encoded, err := getOrCreateSalt(ctx, redisClient)
		r.NoError(err)

		salt, parallelism, err := parseRedisSalt(ctx, encoded)
		r.NoError(err)
		r.Len(salt, len(credentialTestSalt))
		r.EqualValues(kdfParallelism, parallelism)

		stored, err := redisClient.HGet(ctx, redisHashKey, redisHFieldSalt).Result()
		r.NoError(err)
		r.Equal(strconv.Itoa(kdfParallelism)+":"+base64.StdEncoding.EncodeToString(salt), stored)

		t.Log("initialize a second replica against the same hash")
		again, err := getOrCreateSalt(ctx, redisClient)
		r.NoError(err)
		r.Equal(stored, again, "subsequent replicas use the original salt and parallelism")
	})

	t.Run("legacy deployment without stored parallelism", func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()

		r.NoError(redisClient.FlushAll(ctx).Err())

		t.Log("load a salt written before Redis stored the parallelism")
		legacySalt := base64.StdEncoding.EncodeToString([]byte(credentialTestSalt))
		r.NoError(redisClient.HSet(ctx, redisHashKey, redisHFieldSalt, legacySalt).Err())

		encoded, err := getOrCreateSalt(ctx, redisClient)
		r.NoError(err)

		salt, parallelism, err := parseRedisSalt(ctx, encoded)
		r.NoError(err)
		r.Equal([]byte(credentialTestSalt), salt)
		r.Equal(legacyKDFParallelism(runtime.NumCPU()), parallelism)

		stored, err := redisClient.HGet(ctx, redisHashKey, redisHFieldSalt).Result()
		r.NoError(err)
		r.Equal(legacySalt, stored, "keep the original legacy encoding")
	})

	for _, invalid := range []string{
		"0",
		"256",
		"-1",
		"abc",
		"",
	} {
		t.Run("invalid stored parallelism "+invalid, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()

			r.NoError(redisClient.FlushAll(ctx).Err())

			r.NoError(redisClient.HSet(ctx, redisHashKey, redisHFieldSalt,
				invalid+":"+base64.StdEncoding.EncodeToString([]byte(credentialTestSalt))).Err())

			t.Log("reject invalid parallelism during provider initialization")
			provider := redisCredentialProvider{client: redisClient}
			r.ErrorIs(provider.initialize(ctx), dom.ErrInternal)
		})
	}
}

func Test_deriveKey(t *testing.T) {
	r := require.New(t)
	salt := []byte(credentialTestSalt)
	key := deriveKey("master-password", salt, kdfParallelism)
	r.Len(key, 32)
	r.Equal(key, deriveKey("master-password", salt, kdfParallelism))
	r.NotEqual(key, deriveKey("other-password", salt, kdfParallelism))
	// parallelism is part of the derived key
	r.NotEqual(key, deriveKey("master-password", salt, kdfParallelism+1))
}

type legacyParallelismCase struct {
	numCPU int
	want   uint8
}

func Test_legacyKDFParallelism(t *testing.T) {
	tests := []legacyParallelismCase{
		{
			numCPU: 1,
			want:   1,
		},
		{
			numCPU: 8,
			want:   8,
		},
		{
			numCPU: 255,
			want:   255,
		},
		// truncation to 0 used to panic: fixed parallelism is used
		{
			numCPU: 256,
			want:   kdfParallelism,
		},
		{
			numCPU: 512,
			want:   kdfParallelism,
		},
		// must be truncated, not capped, to derive the same key as before
		{
			numCPU: 300,
			want:   44,
		},
	}
	for _, tt := range tests {
		t.Run(strconv.Itoa(tt.numCPU), func(t *testing.T) {
			r := require.New(t)
			r.Equal(tt.want, legacyKDFParallelism(tt.numCPU))
		})
	}
}

func Test_credsSvc_LegacyKey(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	redisClient := testutil.SetupRedis(t)

	creds := s3.CredentialsV4{
		AccessKeyID:     "legacy_access_key",
		SecretAccessKey: "legacy_secret_key",
	}

	conf := &Config{
		Main: s3StorageName,
		Storages: map[string]Storage{
			s3StorageName: {
				CommonConfig: CommonConfig{Type: dom.S3},
				S3:           &validS3,
			},
		},
		DynamicCredentials: DynamicCredentialsConfig{
			Enabled:        true,
			MasterPassword: legacyMasterPassword,
			PollInterval:   time.Second,
		},
	}

	t.Log("seed a legacy salt and encrypt the credential with host-dependent parallelism")
	salt := []byte(credentialTestSalt)
	r.NoError(redisClient.HSet(ctx, redisHashKey, redisHFieldSalt, base64.StdEncoding.EncodeToString(salt)).Err())

	parallelism := uint8(runtime.NumCPU())
	if parallelism == 0 {
		// Such hosts could never create a legacy key. Exercise the fallback used on restore.
		parallelism = kdfParallelism
	}

	oldKey := argon2.IDKey([]byte(legacyMasterPassword), salt, legacyIterations, legacyMemoryKiB, parallelism, legacyKeyBytes)
	value, err := encryptCredential(creds, oldKey)
	r.NoError(err)

	r.NoError(redisClient.HSet(ctx, redisHashKey, credsToRedisField(dom.S3, s3StorageName, legacyUserAlias), value).Err())
	r.NoError(redisClient.HIncrBy(ctx, redisHashKey, redisHFieldVersion, 1).Err())

	t.Log("start the current service and read the legacy pair")
	svc, err := NewCredsSvc(ctx, conf, redisClient)
	r.NoError(err)

	got, err := svc.GetS3Credentials(s3StorageName, legacyUserAlias)
	r.NoError(err)
	r.True(got == creds, "the service must decrypt the original pair")
}

func Test_credsSvc_ListAllUsers(t *testing.T) {
	s3Creds := func(users ...string) *s3.Storage {
		res := &s3.Storage{Credentials: map[string]s3.CredentialsV4{}, StorageAddress: validS3.StorageAddress}
		for _, u := range users {
			res.Credentials[u] = s3.CredentialsV4{AccessKeyID: u + "_id", SecretAccessKey: u + "_key"}
		}
		return res
	}
	swiftCreds := func(users ...string) *swift.Storage {
		res := &swift.Storage{Credentials: map[string]swift.Credentials{}, StorageAddress: validSwift.StorageAddress}
		for _, u := range users {
			res.Credentials[u] = swift.Credentials{Username: u, Password: "password", DomainName: "domain", TenantName: "tenant"}
		}
		return res
	}
	tests := []struct {
		name     string
		storages map[string]Storage
		want     []string
	}{
		{
			name: "single storage",
			storages: map[string]Storage{
				"a": {CommonConfig: CommonConfig{Type: dom.S3}, S3: s3Creds("u2", "u1")},
			},
			want: []string{"u1", "u2"},
		},
		{
			name: "overlapping users across storages and types",
			storages: map[string]Storage{
				"a": {CommonConfig: CommonConfig{Type: dom.S3}, S3: s3Creds("u3", "u1")},
				"b": {CommonConfig: CommonConfig{Type: dom.S3}, S3: s3Creds("u1", "u2")},
				"c": {CommonConfig: CommonConfig{Type: dom.Swift}, Swift: swiftCreds("u4", "u1")},
			},
			want: []string{"u1", "u2", "u3", "u4"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			s, err := NewCredsSvc(t.Context(), &Config{Storages: tt.storages}, nil)
			r.NoError(err)
			r.Equal(tt.want, s.ListAllUsers())
		})
	}

	t.Run("dynamic credentials", func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()
		pollInterval := 50 * time.Millisecond
		conf := &Config{
			Storages: map[string]Storage{
				"a": {CommonConfig: CommonConfig{Type: dom.S3}, S3: s3Creds("u1")},
				"b": {CommonConfig: CommonConfig{Type: dom.S3}, S3: s3Creds("u2")},
				"c": {CommonConfig: CommonConfig{Type: dom.Swift}, Swift: swiftCreds("u1")},
			},
			DynamicCredentials: DynamicCredentialsConfig{
				Enabled:           true,
				DisableEncryption: true,
				PollInterval:      pollInterval,
			},
		}
		s, err := NewCredsSvc(ctx, conf, testutil.SetupRedis(t))
		r.NoError(err)
		r.Equal([]string{"u1", "u2"}, s.ListAllUsers())

		r.NoError(s.SetS3Credentials(ctx, "b", "u1", s3.CredentialsV4{AccessKeyID: "dyn_id1", SecretAccessKey: "dyn_key1"}))
		r.NoError(s.SetS3Credentials(ctx, "b", "u3", s3.CredentialsV4{AccessKeyID: "dyn_id3", SecretAccessKey: "dyn_key3"}))
		r.NoError(s.SetSwiftCredentials(ctx, "c", "u0", swift.Credentials{Username: "u0", Password: "password", DomainName: "domain", TenantName: "tenant"}))
		r.Eventually(func() bool {
			return slices.Equal([]string{"u0", "u1", "u2", "u3"}, s.ListAllUsers())
		}, pollInterval*10, pollInterval/2, "dynamic users must be merged with config users, deduplicated and sorted")
	})
}
