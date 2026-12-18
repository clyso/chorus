package objstore

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"runtime"
	"slices"
	"strconv"
	"testing"
	"time"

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
	s3Stor                   = "s3storage"
	swiftStor                = "swiftstorage"
	legacyRedisPassword      = "superseretlongpassword"
	legacySaltBytes          = "0123456789abcdef"
	legacyRedisAlias         = "legacy_user"
	credentialPollInterval   = 100 * time.Millisecond
	credentialRefreshTimeout = 2 * credentialPollInterval
	firstEncryptedTimeout    = 2 * time.Second
	unknownStorage           = "unknownstorage"
	s3A                      = "s3storagea"
	s3B                      = "s3storageb"
	swiftA                   = "swiftstoragea"
	swiftB                   = "swiftstorageb"
)

func Test_credsSvc_Disabled(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	conf := &Config{
		Main: s3Stor,
		Storages: map[string]Storage{
			s3Stor: {
				CommonConfig: CommonConfig{Type: dom.S3},
				S3:           &validS3,
			},
			swiftStor: {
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
		err := s.HasUser(s3Stor, validUser)
		r.NoError(err)
		err = s.HasUser(swiftStor, validUser)
		r.NoError(err)

		// unknown storage
		err = s.HasUser(unknownStorage, validUser)
		r.ErrorIs(err, dom.ErrInvalidArg)

		// unknown user
		err = s.HasUser(s3Stor, "unknownuser")
		r.ErrorIs(err, dom.ErrInvalidArg)
		err = s.HasUser(swiftStor, "unknownuser")
		r.ErrorIs(err, dom.ErrInvalidArg)
	})

	t.Run("GetCreds", func(t *testing.T) {
		r := require.New(t)
		s3Creds, err := s.GetS3Credentials(ctx, s3Stor, validUser)
		r.NoError(err)
		r.NoError(s3Creds.Validate())

		swiftCreds, err := s.GetSwiftCredentials(ctx, swiftStor, validUser)
		r.NoError(err)
		r.NoError(swiftCreds.Validate())

		// unknown storage
		_, err = s.GetS3Credentials(ctx, unknownStorage, validUser)
		r.Error(err)
		_, err = s.GetSwiftCredentials(ctx, unknownStorage, validUser)
		r.Error(err)

		// unknown user
		_, err = s.GetS3Credentials(ctx, s3Stor, "unknownuser")
		r.Error(err)
		_, err = s.GetSwiftCredentials(ctx, swiftStor, "unknownuser")
		r.Error(err)
	})

	t.Run("SetCreds", func(t *testing.T) {
		r := require.New(t)
		validS3Creds := s3.CredentialsV4{
			AccessKeyID:     "new_access_key",
			SecretAccessKey: "new_secret_key",
		}
		r.NoError(validS3Creds.Validate())
		err := s.SetS3Credentials(ctx, s3Stor, validUser, validS3Creds)
		r.Error(err, "cannot update creds when dynamic credentials disabled")

		err = s.SetS3Credentials(ctx, s3Stor, "new_user", validS3Creds)
		r.Error(err, "cannot add creds when dynamic credentials disabled")
	})

	t.Run("FindS3Credentials", func(t *testing.T) {
		r := require.New(t)
		creds := validS3.Credentials[validUser]

		user, gotCreds, err := s.FindS3Credentials(ctx, s3Stor, creds.AccessKeyID)
		r.NoError(err)
		r.EqualValues(creds, gotCreds)
		r.Equal(validUser, user)

		// unknown access key
		_, _, err = s.FindS3Credentials(ctx, s3Stor, "unknown_access_key")
		r.Error(err)
		// swift storage
		_, _, err = s.FindS3Credentials(ctx, swiftStor, creds.AccessKeyID)
		r.Error(err)
		// secret key match is not supported
		_, _, err = s.FindS3Credentials(ctx, s3Stor, creds.SecretAccessKey)
		r.Error(err)
	})

	t.Run("GetS3Address", func(t *testing.T) {
		r := require.New(t)
		addr, err := s.GetS3Address(s3Stor)
		r.NoError(err)
		expectedAddr := validS3.StorageAddress
		r.EqualValues(expectedAddr, addr)

		// unknown storage
		_, err = s.GetS3Address(unknownStorage)
		r.Error(err)

		//swift storage
		_, err = s.GetS3Address(swiftStor)
		r.Error(err)
	})

	t.Run("GetSwiftAddress", func(t *testing.T) {
		r := require.New(t)
		addr, err := s.GetSwiftAddress(swiftStor)
		r.NoError(err)
		expectedAddr := validSwift.StorageAddress
		r.EqualValues(expectedAddr, addr)
		// unknown storage
		_, err = s.GetSwiftAddress(unknownStorage)
		r.Error(err)
		// s3 storage
		_, err = s.GetSwiftAddress(s3Stor)
		r.Error(err)
	})
}

type credentialDistributionCase struct {
	name              string
	disableEncryption bool
}

func Test_credsSvc_Enabled(t *testing.T) {
	cases := []credentialDistributionCase{
		{name: "encrypted"},
		{
			name:              "plaintext",
			disableEncryption: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			client := testutil.SetupRedis(t)

			config := &Config{
				Main: s3Stor,
				Storages: map[string]Storage{
					s3Stor: {
						CommonConfig: CommonConfig{Type: dom.S3},
						S3:           &validS3,
					},
					swiftStor: {
						CommonConfig: CommonConfig{Type: dom.Swift},
						Swift:        &validSwift,
					},
				},
				DynamicCredentials: DynamicCredentialsConfig{
					Enabled:           true,
					DisableEncryption: tc.disableEncryption,
					MasterPassword:    legacyRedisPassword,
					PollInterval:      credentialPollInterval,
				},
			}

			t.Log("Starting two replicas with matching inline S3 and Swift users")
			first, err := NewCredsSvc(ctx, config, client)
			r.NoError(err)
			second, err := NewCredsSvc(ctx, config, client)
			r.NoError(err)
			replicas := []CredsService{
				first,
				second,
			}

			pair := s3.CredentialsV4{
				AccessKeyID:     "dynamic_access_key",
				SecretAccessKey: "dynamic_secret_key",
			}
			account := swift.Credentials{
				Username:   "dynamic_swift_user",
				Password:   "dynamic_swift_password",
				DomainName: "dynamic_domain",
				TenantName: "dynamic_tenant",
			}

			r.NoError(pair.Validate())
			r.NoError(account.Validate())
			for _, service := range replicas {
				checkCredentialWriteRestrictions(t, service, pair, account)
			}

			t.Log("The first replica publishes an S3 user and immediately serves its own write")
			r.NoError(first.SetS3Credentials(ctx, s3Stor, dynamicAlias, pair))
			local, err := first.GetS3Credentials(ctx, s3Stor, dynamicAlias)
			r.NoError(err)
			r.Equal(pair, local)

			// Only the first encrypted record requires the other replica to derive a key.
			timeout := credentialRefreshTimeout
			if !tc.disableEncryption {
				timeout = firstEncryptedTimeout
			}
			r.EventuallyWithT(func(c *assert.CollectT) {
				check := require.New(c)
				remote, err := second.GetS3Credentials(ctx, s3Stor, dynamicAlias)
				check.NoError(err)
				check.Equal(pair, remote)
			}, timeout, credentialPollInterval/2)

			t.Log("Checking reverse lookup and storage isolation before adding a Swift account")
			for _, service := range replicas {
				checkS3OnlyAlias(t, service, pair)
			}

			t.Log("Rotating the S3 keys and adding a Swift account on the second replica")
			updated := s3.CredentialsV4{
				AccessKeyID:     "updated_access_key",
				SecretAccessKey: "updated_secret_key",
			}
			r.NoError(second.SetS3Credentials(ctx, s3Stor, dynamicAlias, updated))
			r.NoError(second.SetSwiftCredentials(ctx, swiftStor, dynamicAlias, account))
			checkCredentialDistribution(t, second, updated, account)

			r.EventuallyWithT(func(c *assert.CollectT) {
				check := require.New(c)
				gotS3, err := first.GetS3Credentials(ctx, s3Stor, dynamicAlias)
				check.NoError(err)
				check.Equal(updated, gotS3)

				gotSwift, err := first.GetSwiftCredentials(ctx, swiftStor, dynamicAlias)
				check.NoError(err)
				check.Equal(account, gotSwift)
			}, credentialRefreshTimeout, credentialPollInterval/2)
			checkCredentialDistribution(t, first, updated, account)

			t.Log("Checking the stored payload independently of the in-memory credentials")
			field := credsToRedisField(dom.S3, s3Stor, dynamicAlias)
			raw, err := client.HGet(ctx, redisHashKey, field).Result()
			r.NoError(err)
			var stored s3.CredentialsV4
			if !tc.disableEncryption {
				r.Error(json.Unmarshal([]byte(raw), &stored))
			}
			decoded, err := first.current.Load().encryption.decode(raw)
			r.NoError(err)
			r.NoError(json.Unmarshal(decoded, &stored))
			r.Equal(updated, stored)
		})
	}
}

func checkCredentialWriteRestrictions(t *testing.T, service CredsService, pair s3.CredentialsV4, account swift.Credentials) {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()

	r.EqualError(service.HasUser(unknownStorage, validUser), fmt.Sprintf("NotFound: unknown storage %q", unknownStorage))
	r.EqualError(service.HasUser(s3Stor, "unknownuser"), fmt.Sprintf("NotFound: unknown user %q for storage %q", "unknownuser", s3Stor))
	r.ErrorIs(service.SetS3Credentials(ctx, unknownStorage, dynamicAlias, pair), dom.ErrInvalidArg)
	r.ErrorIs(service.SetSwiftCredentials(ctx, unknownStorage, dynamicAlias, account), dom.ErrInvalidArg)

	r.ErrorIs(service.SetS3Credentials(ctx, swiftStor, dynamicAlias, pair), dom.ErrInvalidArg)
	r.ErrorIs(service.SetSwiftCredentials(ctx, s3Stor, dynamicAlias, account), dom.ErrInvalidArg)
	r.ErrorIs(service.SetS3Credentials(ctx, s3Stor, validUser, pair), dom.ErrInvalidArg)
	r.ErrorIs(service.SetSwiftCredentials(ctx, swiftStor, validUser, account), dom.ErrInvalidArg)

	r.ErrorIs(service.SetS3Credentials(ctx, s3Stor, dynamicAlias, s3.CredentialsV4{}), dom.ErrInvalidArg)
	r.ErrorIs(service.SetSwiftCredentials(ctx, swiftStor, dynamicAlias, swift.Credentials{}), dom.ErrInvalidArg)

	storages := []string{
		s3Stor,
		swiftStor,
	}
	for _, storage := range storages {
		r.NoError(service.HasUser(storage, validUser))
		r.ErrorIs(service.HasUser(storage, dynamicAlias), dom.ErrNotFound)
		r.Equal([]string{validUser}, service.ListUsers(storage))
	}
}

func checkS3OnlyAlias(t *testing.T, service CredsService, pair s3.CredentialsV4) {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()

	_, err := service.GetSwiftCredentials(ctx, swiftStor, dynamicAlias)
	r.ErrorIs(err, dom.ErrNotFound)
	_, err = service.GetSwiftCredentials(ctx, s3Stor, dynamicAlias)
	r.ErrorIs(err, dom.ErrNotFound)
	_, err = service.GetS3Credentials(ctx, swiftStor, dynamicAlias)
	r.ErrorIs(err, dom.ErrNotFound)

	r.NoError(service.HasUser(s3Stor, dynamicAlias))
	r.ErrorIs(service.HasUser(swiftStor, dynamicAlias), dom.ErrNotFound)
	r.ElementsMatch([]string{
		validUser,
		dynamicAlias,
	}, service.ListUsers(s3Stor))
	r.Equal([]string{validUser}, service.ListUsers(swiftStor))

	inline := validS3.Credentials[validUser]
	user, keys, err := service.FindS3Credentials(ctx, s3Stor, inline.AccessKeyID)
	r.NoError(err)
	r.Equal(validUser, user)
	r.Equal(inline, keys)

	user, keys, err = service.FindS3Credentials(ctx, s3Stor, pair.AccessKeyID)
	r.NoError(err)
	r.Equal(dynamicAlias, user)
	r.Equal(pair, keys)

	_, _, err = service.FindS3Credentials(ctx, s3Stor, pair.SecretAccessKey)
	r.ErrorIs(err, dom.ErrNotFound)
	_, _, err = service.FindS3Credentials(ctx, swiftStor, pair.AccessKeyID)
	r.ErrorIs(err, dom.ErrNotFound)
}

func checkCredentialDistribution(t *testing.T, service CredsService, pair s3.CredentialsV4, account swift.Credentials) {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()

	inlineS3, err := service.GetS3Credentials(ctx, s3Stor, validUser)
	r.NoError(err)
	r.Equal(validS3.Credentials[validUser], inlineS3)
	inlineSwift, err := service.GetSwiftCredentials(ctx, swiftStor, validUser)
	r.NoError(err)
	r.Equal(validSwift.Credentials[validUser], inlineSwift)

	storedS3, err := service.GetS3Credentials(ctx, s3Stor, dynamicAlias)
	r.NoError(err)
	r.Equal(pair, storedS3)
	storedSwift, err := service.GetSwiftCredentials(ctx, swiftStor, dynamicAlias)
	r.NoError(err)
	r.Equal(account, storedSwift)

	storages := []string{
		s3Stor,
		swiftStor,
	}
	wantUsers := []string{
		validUser,
		dynamicAlias,
	}
	for _, storage := range storages {
		r.NoError(service.HasUser(storage, validUser))
		r.NoError(service.HasUser(storage, dynamicAlias))
		r.ElementsMatch(wantUsers, service.ListUsers(storage))
	}
}

type dynamicConfigCase struct {
	name    string
	conf    DynamicCredentialsConfig
	wantErr bool
}

func TestDynamicCredentialsConfig_Validate(t *testing.T) {
	tests := []dynamicConfigCase{
		{
			name: "valid encryption enabled",
			conf: DynamicCredentialsConfig{
				Enabled:           true,
				DisableEncryption: false,
				MasterPassword:    legacyRedisPassword,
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

func TestMissingReplicationAlias(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	config := redisTestConfig(false)
	config.Storages[otherStorage] = Storage{
		CommonConfig: CommonConfig{Type: dom.S3},
		S3:           &s3.Storage{},
	}
	config.Storages[referenceS3].S3.Credentials = map[string]s3.CredentialsV4{
		referenceAlias: redisTestPair(),
	}
	id := entity.UniversalFromUserReplication(entity.UserReplicationPolicy{
		User:        referenceAlias,
		FromStorage: referenceS3,
		ToStorage:   otherStorage,
	})

	t.Log("A missing dynamic alias reports NotFound until a replica observes it")
	dynamic, err := NewCredsSvc(ctx, config, testutil.SetupRedis(t))
	r.NoError(err)
	r.ErrorIs(dynamic.HasUser(otherStorage, referenceAlias), dom.ErrNotFound)
	r.ErrorIs(dynamic.ValidateReplicationID(id), dom.ErrNotFound)

	t.Log("A missing static alias remains an invalid argument for management API callers")
	config.DynamicCredentials.Enabled = false
	static, err := NewCredsSvc(ctx, config, nil)
	r.NoError(err)
	r.ErrorIs(static.HasUser(otherStorage, referenceAlias), dom.ErrInvalidArg)
	err = static.ValidateReplicationID(id)
	r.ErrorIs(err, dom.ErrInvalidArg)
	r.ErrorContains(err, otherStorage)
	r.ErrorContains(err, referenceAlias)
}

type replicationCredentialCase struct {
	name              string
	dynamicS3Users    map[string]map[string]s3.CredentialsV4
	dynamicSwiftUsers map[string]map[string]swift.Credentials
	in                entity.UniversalReplicationID
	wantErr           bool
}

func Test_credsSvc_ValidateReplicationID(t *testing.T) {
	conf := &Config{
		DynamicCredentials: DynamicCredentialsConfig{
			Enabled:           true,
			DisableEncryption: true,
			MasterPassword:    legacyRedisPassword,
			PollInterval:      credentialPollInterval,
		},
		Main: s3A,
		Storages: map[string]Storage{
			s3A: {
				CommonConfig: CommonConfig{Type: dom.S3},
				S3:           &validS3,
			},
			s3B: {
				CommonConfig: CommonConfig{Type: dom.S3},
				S3:           &validS3,
			},
			swiftA: {
				CommonConfig: CommonConfig{Type: dom.Swift},
				Swift:        &validSwift,
			},
			swiftB: {
				CommonConfig: CommonConfig{Type: dom.Swift},
				Swift:        &validSwift,
			},
		},
	}
	tests := []replicationCredentialCase{
		{
			name: "valid same bucket replication ID",
			in: entity.UniversalFromBucketReplication(entity.BucketReplicationPolicy{
				User:        validUser,
				FromStorage: s3A,
				FromBucket:  "bucketA",
				ToStorage:   s3A,
				ToBucket:    "bucketB",
			}),
			wantErr: false,
		},
		{
			name: "valid different bucket replication ID",
			in: entity.UniversalFromBucketReplication(entity.BucketReplicationPolicy{
				User:        validUser,
				FromStorage: swiftA,
				FromBucket:  "bucketA",
				ToStorage:   swiftB,
				ToBucket:    "bucketA",
			}),
			wantErr: false,
		},
		{
			name: "valid user replication",
			in: entity.UniversalFromUserReplication(entity.UserReplicationPolicy{
				User:        validUser,
				FromStorage: s3A,
				ToStorage:   s3B,
			}),
			wantErr: false,
		},
		// same valid but with dynamic users
		{
			name: "valid same bucket replication ID with dynamic user",
			dynamicS3Users: map[string]map[string]s3.CredentialsV4{
				s3A: {
					"dynamicuser": {
						AccessKeyID:     "dynamic_access_key",
						SecretAccessKey: "dynamic_secret_key",
					},
				},
			},
			in: entity.UniversalFromBucketReplication(entity.BucketReplicationPolicy{
				User:        "dynamicuser",
				FromStorage: s3A,
				FromBucket:  "bucketA",
				ToStorage:   s3A,
				ToBucket:    "bucketB",
			}),
			wantErr: false,
		},
		{
			name: "valid dynamic user level replication",
			dynamicSwiftUsers: map[string]map[string]swift.Credentials{
				swiftA: {
					"dynamicuser": {
						Username:   "dynamic_swift_user",
						Password:   "dynamic_swift_password",
						DomainName: "dynamic_domain",
						TenantName: "dynamic_tenant",
					},
				},
				swiftB: {
					"dynamicuser": {
						Username:   "dynamic_swift_user",
						Password:   "dynamic_swift_password",
						DomainName: "dynamic_domain",
						TenantName: "dynamic_tenant",
					},
				},
			},
			in: entity.UniversalFromUserReplication(entity.UserReplicationPolicy{
				User:        "dynamicuser",
				FromStorage: swiftA,
				ToStorage:   swiftB,
			}),
			wantErr: false,
		},
		// invalid for storage types mismatch
		{
			name: "invalid storage type mismatch",
			in: entity.UniversalFromUserReplication(entity.UserReplicationPolicy{
				User:        validUser,
				FromStorage: s3A,
				ToStorage:   swiftA,
			}),
			wantErr: true,
		},
		// invalid unknown from storage
		{
			name: "invalid unknown from storage",
			in: entity.UniversalFromUserReplication(entity.UserReplicationPolicy{
				User:        validUser,
				FromStorage: unknownStorage,
				ToStorage:   s3B,
			}),
			wantErr: true,
		},
		// invalid unknown to storage
		{
			name: "invalid unknown to storage",
			in: entity.UniversalFromUserReplication(entity.UserReplicationPolicy{
				User:        validUser,
				FromStorage: s3A,
				ToStorage:   unknownStorage,
			}),
			wantErr: true,
		},
		// invalid unknown user
		{
			name: "invalid unknown user",
			in: entity.UniversalFromUserReplication(entity.UserReplicationPolicy{
				User:        "unknownuser",
				FromStorage: s3A,
				ToStorage:   s3B,
			}),
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			service, err := NewCredsSvc(ctx, conf, testutil.SetupRedis(t))
			r.NoError(err)

			for storage, users := range tt.dynamicS3Users {
				for alias, pair := range users {
					r.NoError(service.SetS3Credentials(ctx, storage, alias, pair))
				}
				r.Len(service.ListUsers(storage), len(users)+1, "dynamic users plus the inline S3 user")
			}
			for storage, users := range tt.dynamicSwiftUsers {
				for alias, account := range users {
					r.NoError(service.SetSwiftCredentials(ctx, storage, alias, account))
				}
				r.Len(service.ListUsers(storage), len(users)+1, "dynamic users plus the inline Swift user")
			}

			err = service.ValidateReplicationID(tt.in)
			if tt.wantErr {
				r.Error(err)
			} else {
				r.NoError(err)
			}
		})
	}
}

func TestRedisCredentialSalt(t *testing.T) {
	t.Run("new deployment stores fixed parallelism on its first write", func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()
		client := testutil.SetupRedis(t)
		writer, err := NewCredsSvc(ctx, redisTestConfig(true), client)
		r.NoError(err)

		count, err := client.Exists(ctx, redisHashKey).Result()
		r.NoError(err)
		r.Zero(count, "startup must not create a salt or require Redis write access")

		r.NoError(writer.SetS3Credentials(ctx, referenceS3, referenceAlias, redisTestPair()))
		stored, err := client.HGet(ctx, redisHashKey, redisHFieldSalt).Result()
		r.NoError(err)
		salt, parallelism, err := decodeSalt(ctx, stored)
		r.NoError(err)
		r.Len(salt, len(legacySaltBytes), "new records must keep the original Redis salt length")
		r.EqualValues(kdfParallelism, parallelism)
		r.Equal(fmt.Sprintf("%d:%s", kdfParallelism, base64.StdEncoding.EncodeToString(salt)), stored)

		t.Log("A second writer must pick up the first salt and keep the original records readable")
		another, err := NewCredsSvc(ctx, redisTestConfig(true), client)
		r.NoError(err)
		r.NoError(another.SetS3Credentials(ctx, referenceS3, dynamicAlias, redisTestPair()))
		current, err := client.HGet(ctx, redisHashKey, redisHFieldSalt).Result()
		r.NoError(err)
		r.Equal(stored, current)
		r.NoError(writer.sync(ctx))
		got, err := writer.GetS3Credentials(ctx, referenceS3, dynamicAlias)
		r.NoError(err)
		r.Equal(redisTestPair(), got)
	})

	t.Run("legacy deployment without stored parallelism", func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()
		client := testutil.SetupRedis(t)
		legacySalt := base64.StdEncoding.EncodeToString([]byte(legacySaltBytes))
		r.NoError(client.HSet(ctx, redisHashKey, redisHFieldSalt, legacySalt).Err())

		salt, parallelism, err := decodeSalt(ctx, legacySalt)
		r.NoError(err)
		r.Equal([]byte(legacySaltBytes), salt)
		r.Equal(legacyKDFParallelism(runtime.NumCPU()), parallelism)

		writer, err := NewCredsSvc(ctx, redisTestConfig(true), client)
		r.NoError(err)
		r.NoError(writer.SetS3Credentials(ctx, referenceS3, referenceAlias, redisTestPair()))
		stored, err := client.HGet(ctx, redisHashKey, redisHFieldSalt).Result()
		r.NoError(err)
		r.Equal(legacySalt, stored)
	})

	invalidParallelism := []string{
		"0",
		"256",
		"-1",
		"abc",
		"",
	}
	for _, invalid := range invalidParallelism {
		t.Run("invalid stored parallelism "+invalid, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			client := testutil.SetupRedis(t)
			stored := fmt.Sprintf("%s:%s", invalid, base64.StdEncoding.EncodeToString([]byte(legacySaltBytes)))
			r.NoError(client.HSet(ctx, redisHashKey, redisHFieldSalt, stored).Err())

			_, err := NewCredsSvc(ctx, redisTestConfig(true), client)
			r.ErrorIs(err, dom.ErrInternal)
		})
	}
}

func Test_deriveKey(t *testing.T) {
	r := require.New(t)
	salt := []byte(legacySaltBytes)
	key := deriveKey("master-password", salt, kdfParallelism)
	r.Len(key, 32)
	r.Equal(key, deriveKey("master-password", salt, kdfParallelism))
	r.NotEqual(key, deriveKey("other-password", salt, kdfParallelism))
	// parallelism is part of the derived key
	r.NotEqual(key, deriveKey("master-password", salt, kdfParallelism+1))
}

type parallelismCase struct {
	numCPU int
	want   uint8
}

func Test_legacyKDFParallelism(t *testing.T) {
	tests := []parallelismCase{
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
		// The released derivation truncated counts above 255 to eight bits.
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
	c := testutil.SetupRedis(t)
	creds := s3.CredentialsV4{
		AccessKeyID:     "legacy_access_key",
		SecretAccessKey: "legacy_secret_key",
	}

	conf := &Config{
		Main: s3Stor,
		Storages: map[string]Storage{
			s3Stor: {
				CommonConfig: CommonConfig{Type: dom.S3},
				S3:           &validS3,
			},
		},
		DynamicCredentials: DynamicCredentialsConfig{
			Enabled:        true,
			MasterPassword: legacyRedisPassword,
			PollInterval:   time.Second,
		},
	}

	t.Log("Seeding the original Redis hash before the parallelism was part of the salt")
	salt := []byte(legacySaltBytes)
	r.NoError(c.HSet(ctx, redisHashKey, redisHFieldSalt, base64.StdEncoding.EncodeToString(salt)).Err())

	// Pin the released Argon2id parameters and the original JSON field names.
	parallelism := uint8(runtime.NumCPU())
	if parallelism == 0 {
		// The original writer could not run on a multiple of 256 CPUs.
		// Simulate data from a host matching the supported fallback.
		parallelism = kdfParallelism
	}
	oldKey := argon2.IDKey([]byte(legacyRedisPassword), salt, 3, 64*1024, parallelism, 32)
	block, err := aes.NewCipher(oldKey)
	r.NoError(err)
	gcm, err := cipher.NewGCM(block)
	r.NoError(err)

	// The released encoding explicitly prepended the nonce. Generate that format
	// independently of the current credential encoder.
	raw := []byte(`{"AccessKeyID":"legacy_access_key","SecretAccessKey":"legacy_secret_key"}`)
	nonce := []byte("legacy-nonce")
	value := base64.StdEncoding.EncodeToString(gcm.Seal(nonce, nonce, raw, nil))
	r.NoError(c.HSet(ctx, redisHashKey, "S3:s3storage:legacy_user", value).Err())
	r.NoError(c.HIncrBy(ctx, redisHashKey, redisHFieldVersion, 1).Err())

	t.Log("Opening the earlier credential with the current service")
	svc, err := NewCredsSvc(ctx, conf, c)
	r.NoError(err)
	got, err := svc.GetS3Credentials(ctx, s3Stor, legacyRedisAlias)
	r.NoError(err)
	r.Equal(creds, got)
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
