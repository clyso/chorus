// Copyright 2025 Clyso GmbH
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package env

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	_ "embed"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"text/template"
	"time"

	"git.deuxfleurs.fr/garage-sdk/garage-admin-sdk-golang"
	"github.com/alicebob/miniredis/v2"
	"github.com/containerd/errdefs"
	"github.com/gophercloud/gophercloud/v2"
	"github.com/gophercloud/gophercloud/v2/openstack"
	"github.com/gophercloud/gophercloud/v2/openstack/identity/v3/domains"
	"github.com/gophercloud/gophercloud/v2/openstack/identity/v3/endpoints"
	"github.com/gophercloud/gophercloud/v2/openstack/identity/v3/projects"
	"github.com/gophercloud/gophercloud/v2/openstack/identity/v3/roles"
	"github.com/gophercloud/gophercloud/v2/openstack/identity/v3/services"
	"github.com/gophercloud/gophercloud/v2/openstack/identity/v3/users"
	"github.com/gophercloud/gophercloud/v2/pagination"
	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
	"github.com/moby/moby/api/types/container"
	vaultapi "github.com/openbao/openbao/api/v2"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	CVaultImage           = "hashicorp/vault@sha256:dfa48c2fa2b0099ccb47681ec5c4804bf5aec9d6879ecfee07ad4b92a5427ad6"
	COpenBaoImage         = "quay.io/openbao/openbao@sha256:ba4b133eb9586630024e71a617e66f37f29cc3534cdd46a6233e098ceded8dc9"
	CVaultPort            = 8200
	CVaultMount           = "chorus-kv"
	CVaultCommand         = "vault"
	COpenBaoCommand       = "bao"
	CVaultConfigPath      = "/etc/chorus-vault.hcl"
	CVaultCertificatePath = "/etc/chorus-vault.crt"
	CVaultKeyPath         = "/etc/chorus-vault.key"
	CVaultCAFile          = "ca.pem"
	CVaultFileMode        = 0o600
	// Docker copies files as root. The isolated test servers run as vault or openbao.
	CVaultContainerFileMode = 0o444
	CVaultStartupTimeout    = 45 * time.Second
	CVaultRequestTimeout    = 5 * time.Second
	CVaultBodyLimit         = 1 << 20
	CVaultTokenTTL          = 10 * time.Minute
	CVaultCertValidity      = 24 * time.Hour
	CVaultCertClockSkew     = time.Minute
	CVaultCASerial          = 1
	CVaultServerSerial      = 2
	CVaultUnsealShares      = 1
	CVaultEngine            = "kv-v2"
	CVaultLogTimeout        = time.Second

	CRedisImage    = "redis:8.4.0-alpine"
	CRedisPort     = 6379
	CRedisPassword = "password"

	CKeystoneImage                    = "ghcr.io/aiivashchenko/docker-keystone:30.0.0"
	CKeystoneExternalPort             = 5000
	CKeystoneAdminPort                = 35357
	CKeystoneAdminUsername            = "admin"
	CKeystoneAdminPassword            = "password"
	CKeystoneAdminDomainName          = "Default"
	CKeystoneAdminTenantName          = "admin"
	CkeystoneAdminRoleName            = "admin"
	CKeystoneObjectStoreServiceType   = "object-store"
	CKeystoneServiceProjectName       = "service"
	CKeystoneSwiftServiceName         = "swift"
	CKeystoneSwiftUsername            = "swift"
	CKeystoneSwiftPassword            = "swiftpass"
	CKeystoneSwiftEndpointName        = "swift"
	CKeystoneSwiftEndpointURLTemplate = "http://%s:%d/v1/AUTH_$(tenant_id)s"
	CKeystoneSwiftOperatorRole        = "swift-operator"
	CKeystoneSwiftResellerRole        = "swift-reseller"
	CKeystoneCephUsername             = "ceph"
	CKeystoneCephPassword             = "cephpass"
	CKeystoneCephServiceName          = "ceph"
	CKeystoneCephEndpointName         = "ceph"
	CKeystoneCephEndpointURLTemplate  = "http://%s:%d/swift/v1/AUTH_$(tenant_id)s"
	CKeystoneCephOperatorRole         = "ceph-operator"
	CKeystoneCephResellerRole         = "ceph-reseller"

	CGoFakeS3EC2AccessToken = "a7f1e798b7c2417cba4a02de97dc3cdc"
	CGoFakeS3EC2SecretToken = "18f4f6761ada4e3795fa5273c30349b9"

	CSwiftImage = "ghcr.io/aiivashchenko/docker-swift:2.37.0"
	CSwiftPort  = 8080

	CMinioImage          = "pgsty/minio:RELEASE.2026-08-04T00-00-00Z"
	CMinioUsername       = "minioadmin"
	CMinioPassword       = "minioadmin"
	CMinioS3Port         = 9000
	CMinioManagementPort = 9001
	// CMinioKMSKey protects only the test containers.
	CMinioKMSKey = "IyqsU3kMFloCNup4BsZtf/rmfHVcTgznO2F25CkEH1g="

	CGarageImage             = "dxflrs/garage:v1.0.1"
	CGarageReplicationFactor = 1
	CGarageLayoutVersion     = 1
	CGarageRPCSecret         = "d90f9a1e0d5c4a5d8f1b7c3e6a2d4b8f0c1e3a5d7b9f2c4e6a8d0b1f3c5e7a9d"
	CGarageS3Port            = 3900
	CGarageRPCPort           = 3901
	CGarageAdminPort         = 3903
	CGarageRegion            = "garage"
	CGarageZone              = "dc1"

	CGarageCapacityBytes  = 1_000_000_000
	CGarageKeyName        = "chorus"
	CGarageAccessToken    = "GK0123456789abcdef01234567"
	CGarageSecretToken    = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	CGarageAdminToken     = "garage-admin-token"
	CGarageConfigPath     = "/etc/garage.toml"
	CGarageHealthInterval = 200 * time.Millisecond

	CSeaweedFSImage        = "chrislusf/seaweedfs:3.80"
	CSeaweedFSS3Port       = 8333
	CSeaweedFSMasterPort   = 9333
	CSeaweedFSFilerPort    = 8888
	CSeaweedFSIdentityName = "chorus"
	CSeaweedFSAccessToken  = "seaweedfsaccesskey"
	CSeaweedFSSecretToken  = "seaweedfssecretkey"
	CSeaweedFSS3ConfigPath = "/etc/seaweedfs/s3.json"

	CCephImage                 = "ghcr.io/clyso/ceph-test:v19"
	CCephDemoUID               = "cephuid"
	CCephSystemUserUID         = "superuser"
	CCephSystemUserDisplayName = "superuser"
	CCephSystemUserAccessToken = "superuser"
	CCephSystemUserSecretToken = "superuser"
	CCephAPIPort               = 8080

	CContainerStopDeadline   = 10 * time.Second
	CComponentCleanupTimeout = 30 * time.Second

	CNATPortTemplate = "%d/tcp"
)

var (
	//go:embed proxy-server.conf
	proxyServerConf string
	//go:embed ceph-keystone.conf
	cephKeystoneConf string
	//go:embed vault.hcl
	vaultConf string
	//go:embed garage.toml
	garageConf string
	//go:embed seaweedfs-s3.json
	seaweedFSS3Conf string
)

// ComponentOption configures a test container before it starts.
type ComponentOption interface {
	apply(*ComponentCreationConfig)
}

type disableContainerSTDOut struct{}

func (r *disableContainerSTDOut) apply(cfg *ComponentCreationConfig) {
	cfg.DisabledLogs = append(cfg.DisabledLogs, testcontainers.StdoutLog)
}

type disableContainerSTDErr struct{}

func (r *disableContainerSTDErr) apply(cfg *ComponentCreationConfig) {
	cfg.DisabledLogs = append(cfg.DisabledLogs, testcontainers.StderrLog)
}

type addDependency struct {
	instanceName string
}

func (r *addDependency) apply(cfg *ComponentCreationConfig) {
	cfg.Dependencies = append(cfg.Dependencies, r.instanceName)
}

// WithDisabledSTDOutLog disables STDOUT logs for the container.
func WithDisabledSTDOutLog() ComponentOption {
	return &disableContainerSTDOut{}
}

// WithDisabledSTDErrLog disables STDERR logs for the container.
func WithDisabledSTDErrLog() ComponentOption {
	return &disableContainerSTDErr{}
}

func WithKeystone(instanceName string) ComponentOption {
	return &addDependency{
		instanceName: instanceName,
	}
}

type hostAccessPorts struct {
	ports []int
}

func (r *hostAccessPorts) apply(cfg *ComponentCreationConfig) {
	cfg.HostAccessPorts = append(cfg.HostAccessPorts, r.ports...)
}

func WithHostAccessPorts(ports ...int) ComponentOption {
	return &hostAccessPorts{ports: ports}
}

type region struct {
	name string
}

func (r *region) apply(cfg *ComponentCreationConfig) {
	cfg.Region = r.name
}

// WithRegion sets the region of a MinIO container. MinIO then rejects
// requests signed for any other region.
func WithRegion(name string) ComponentOption {
	return &region{name: name}
}

type minioKMS struct {
	keyID string
}

func (r *minioKMS) apply(cfg *ComponentCreationConfig) {
	cfg.MinioKMSKeyID = r.keyID
}

// WithMinioKMS enables server-side encryption in a MinIO container. Its built-in KMS has only the given key.
func WithMinioKMS(keyID string) ComponentOption {
	return &minioKMS{keyID: keyID}
}

type rgwVault struct {
	instanceName string
	keyID        string
}

func (r *rgwVault) apply(cfg *ComponentCreationConfig) {
	cfg.Dependencies = append(cfg.Dependencies, r.instanceName)
	cfg.RGWVault = r
}

// WithRGWVault enables SSE-KMS in a standalone Ceph container.
// It creates the key in the Vault instance of the same environment.
func WithRGWVault(instanceName, keyID string) ComponentOption {
	return &rgwVault{instanceName: instanceName, keyID: keyID}
}

type ContainerLogConsumer struct {
	disabledLogs  map[string]struct{}
	componentName string
}

func NewContainerLogConsumer(componenetName string, disabled []string) *ContainerLogConsumer {
	d := make(map[string]struct{}, len(disabled))
	for _, logType := range disabled {
		d[logType] = struct{}{}
	}
	return &ContainerLogConsumer{
		componentName: componenetName,
		disabledLogs:  d,
	}
}

func (r *ContainerLogConsumer) Accept(l testcontainers.Log) {
	if _, ok := r.disabledLogs[l.LogType]; ok {
		return
	}
	fmt.Printf("%s %s %s", r.componentName, l.LogType, l.Content)
}

type ContainerHost struct {
	NAT   string
	Local string
}

type ContainerPort struct {
	Exposed   int
	Forwarded int
}

// LocalAddress uses the mapped port reachable from the test process.
func (host ContainerHost) LocalAddress(port ContainerPort) string {
	return net.JoinHostPort(host.Local, strconv.Itoa(port.Forwarded))
}

type ComponentCreationConfig struct {
	InstantiateFunc func(context.Context, *TestEnvironment, string, *ComponentCreationConfig) error
	RGWVault        *rgwVault
	Region          string
	MinioKMSKeyID   string
	Dependencies    []string
	DisabledLogs    []string
	HostAccessPorts []int
	Container       bool
}

type VaultAccessConfig struct {
	Host      ContainerHost
	RootToken string
	CAPEM     []byte
	Port      ContainerPort
}

type RedisAccessConfig struct {
	Host     ContainerHost
	Password string
	Port     ContainerPort
}

type MiniRedisAccessConfig struct {
	Host     string
	Password string
	Port     int
}

type GoFakeS3AccessConfig struct {
	Host        string
	AccessToken string
	SecretToken string
	Port        int
}

type KeystoneAccessConfig struct {
	DefaultDomain  *domains.Domain
	ServiceProject *projects.Project
	Host           ContainerHost
	User           string
	Password       string
	TenantName     string
	ExternalPort   ContainerPort
	AdminPort      ContainerPort
}

func keystoneIdentityEndpoint(host string, port int) string {
	endpoint := url.URL{
		Scheme: "http",
		Host:   net.JoinHostPort(host, strconv.Itoa(port)),
		Path:   "/v3",
	}
	return endpoint.String()
}

type StorageKeystoneAccessConfig struct {
	OperatorRole *roles.Role
	ResellerRole *roles.Role
	EndpointName string
	ServiceType  string
}

type SwiftAccessConfig struct {
	Keystone StorageKeystoneAccessConfig
	Host     ContainerHost
	Port     ContainerPort
}

type MinioAccessConfig struct {
	Host           ContainerHost
	User           string
	Password       string
	S3Port         ContainerPort
	ManagementPort ContainerPort
}

type GarageAccessConfig struct {
	Host        ContainerHost
	Region      string
	AccessToken string
	SecretToken string
	AdminToken  string
	S3Port      ContainerPort
	AdminPort   ContainerPort
}

type SeaweedFSAccessConfig struct {
	Host        ContainerHost
	AccessToken string
	SecretToken string
	S3Port      ContainerPort
	MasterPort  ContainerPort
}

type CephAccessConfig struct {
	Keystone       StorageKeystoneAccessConfig
	Host           ContainerHost
	SystemUser     string
	SystemPassword string
	Port           ContainerPort
}

type SwiftProxyConfigTemplateValues struct {
	AuthHost         string
	AdminTenant      string
	AdminDomain      string
	AdminUser        string
	AdminPassword    string
	OperatorRole     string
	ResellerRole     string
	AdminAuthPort    int
	ExternalAuthPort int
}

type VaultConfigTemplateValues struct {
	CertificatePath string
	KeyPath         string
	Port            int
}

type GarageConfigTemplateValues struct {
	RPCSecret         string
	AdminToken        string
	Region            string
	ReplicationFactor int
	RPCPort           int
	S3Port            int
	AdminPort         int
}

type SeaweedFSS3ConfigTemplateValues struct {
	Name        string
	AccessToken string
	SecretToken string
}

type CephRGWTemplateValues struct {
	AuthHost         string
	AdminProject     string
	AdminDomain      string
	AdminUser        string
	AdminPassword    string
	OperatorRole     string
	ResellerRole     string
	ExternalAuthPort int
	WithKeystone     bool
}

type Terminator func(context.Context) error

type TestEnvironment struct {
	creationConfigs map[string]ComponentCreationConfig
	network         *testcontainers.DockerNetwork
	accessConfigs   map[string]any
	terminators     map[string]Terminator
	lock            sync.Mutex
}

func NewTestEnvironment(ctx context.Context, envConfig map[string]ComponentCreationConfig) (*TestEnvironment, error) {
	configLen := len(envConfig)
	env := &TestEnvironment{
		creationConfigs: envConfig,
		accessConfigs:   make(map[string]any, configLen),
		terminators:     make(map[string]Terminator, configLen),
	}

	cleanupCtx := context.WithoutCancel(ctx)
	for componentName, componentConfig := range envConfig {
		if err := instantiate(ctx, env, componentName, &componentConfig); err != nil {
			setupErr := fmt.Errorf("unable to create component instance %s: %w", componentName, err)
			return nil, errors.Join(setupErr, env.Terminate(cleanupCtx))
		}
	}

	context.AfterFunc(ctx, func() {
		// Callers that rely on cancellation have no return path for cleanup errors.
		if err := env.Terminate(cleanupCtx); err != nil {
			log.Printf("unable to clean up test environment after cancellation: %v", err)
		}
	})

	return env, nil
}

func (r *TestEnvironment) Terminate(ctx context.Context) error {
	// Cancellation can race with explicit teardown. Retry only resources still in use.
	r.lock.Lock()
	defer r.lock.Unlock()

	var errs []error
	for name, terminate := range r.terminators {
		// Containers stop serially. One slow stop must not exhaust the next one's grace period.
		stopCtx, cancel := context.WithTimeout(ctx, CComponentCleanupTimeout)
		err := terminate(stopCtx)
		cancel()
		if err != nil {
			errs = append(errs, fmt.Errorf("unable to stop component %s: %w", name, err))
			continue
		}

		// A retry should only visit resources that failed to terminate.
		delete(r.terminators, name)
	}

	if err := r.removeNetwork(ctx); err != nil {
		errs = append(errs, err)
	}

	return errors.Join(errs...)
}

func (r *TestEnvironment) removeNetwork(ctx context.Context) error {
	if r.network == nil {
		return nil
	}

	ctx, cancel := context.WithTimeout(ctx, CComponentCleanupTimeout)
	defer cancel()

	if err := r.network.Remove(ctx); err != nil {
		return fmt.Errorf("unable to remove network: %w", err)
	}

	// The cancellation callback may run after an explicit Terminate.
	r.network = nil
	return nil
}

func (r *TestEnvironment) GetVaultAccessConfig(instanceName string) (*VaultAccessConfig, error) {
	instanceAccessCfg, ok := r.accessConfigs[instanceName]
	if !ok {
		return nil, fmt.Errorf("unable to find instance %s", instanceName)
	}

	vaultAccessCfg, ok := instanceAccessCfg.(VaultAccessConfig)
	if !ok {
		return nil, fmt.Errorf("instance %s has no Vault access configuration", instanceName)
	}

	return &vaultAccessCfg, nil
}

func (r *TestEnvironment) GetRedisAccessConfig(instanceName string) (*RedisAccessConfig, error) {
	instanceAccessCfg, ok := r.accessConfigs[instanceName]
	if !ok {
		return nil, fmt.Errorf("unable to find instance %s", instanceName)
	}
	redisAccessCfg, ok := instanceAccessCfg.(RedisAccessConfig)
	if !ok {
		return nil, fmt.Errorf("unable to cast instance access cfg %s to redis access cfg", instanceName)
	}
	return &redisAccessCfg, nil
}

func (r *TestEnvironment) GetMiniRedisAccessConfig(instanceName string) (*MiniRedisAccessConfig, error) {
	instanceAccessCfg, ok := r.accessConfigs[instanceName]
	if !ok {
		return nil, fmt.Errorf("unable to find instance %s", instanceName)
	}
	miniRedisAccessCfg, ok := instanceAccessCfg.(MiniRedisAccessConfig)
	if !ok {
		return nil, fmt.Errorf("unable to cast instance access cfg %s to mini redis access cfg", instanceName)
	}
	return &miniRedisAccessCfg, nil
}

func (r *TestEnvironment) GetGoFakeS3AccessConfig(instanceName string) (*GoFakeS3AccessConfig, error) {
	instanceAccessCfg, ok := r.accessConfigs[instanceName]
	if !ok {
		return nil, fmt.Errorf("unable to find instance %s", instanceName)
	}
	goFakeS3AccessCfg, ok := instanceAccessCfg.(GoFakeS3AccessConfig)
	if !ok {
		return nil, fmt.Errorf("unable to cast instance access cfg %s to go fake s3 access cfg", instanceName)
	}
	return &goFakeS3AccessCfg, nil
}

func (r *TestEnvironment) GetKeystoneAccessConfig(instanceName string) (*KeystoneAccessConfig, error) {
	instanceAccessCfg, ok := r.accessConfigs[instanceName]
	if !ok {
		return nil, fmt.Errorf("unable to find instance %s", instanceName)
	}
	keystoneAccessCfg, ok := instanceAccessCfg.(KeystoneAccessConfig)
	if !ok {
		return nil, fmt.Errorf("unable to cast instance access cfg %s to keystone access cfg", instanceName)
	}
	return &keystoneAccessCfg, nil
}

func (r *TestEnvironment) GetSwiftAccessConfig(instanceName string) (*SwiftAccessConfig, error) {
	instanceAccessCfg, ok := r.accessConfigs[instanceName]
	if !ok {
		return nil, fmt.Errorf("unable to find instance %s", instanceName)
	}
	swiftAccessCfg, ok := instanceAccessCfg.(SwiftAccessConfig)
	if !ok {
		return nil, fmt.Errorf("unable to cast instance access cfg %s to swift access cfg", instanceName)
	}
	return &swiftAccessCfg, nil
}

func (r *TestEnvironment) GetMinioAccessConfig(instanceName string) (*MinioAccessConfig, error) {
	instanceAccessCfg, ok := r.accessConfigs[instanceName]
	if !ok {
		return nil, fmt.Errorf("unable to find instance %s", instanceName)
	}
	minioAccessCfg, ok := instanceAccessCfg.(MinioAccessConfig)
	if !ok {
		return nil, fmt.Errorf("unable to cast instance access cfg %s to minio access cfg", instanceName)
	}
	return &minioAccessCfg, nil
}

func (r *TestEnvironment) GetCephAccessConfig(instanceName string) (*CephAccessConfig, error) {
	instanceAccessCfg, ok := r.accessConfigs[instanceName]
	if !ok {
		return nil, fmt.Errorf("unable to find instance %s", instanceName)
	}
	cephAccessCfg, ok := instanceAccessCfg.(CephAccessConfig)
	if !ok {
		return nil, fmt.Errorf("unable to cast instance access cfg %s to ceph access cfg", instanceName)
	}
	return &cephAccessCfg, nil
}

func (r *TestEnvironment) GetGarageAccessConfig(instanceName string) (*GarageAccessConfig, error) {
	instanceAccessCfg, ok := r.accessConfigs[instanceName]
	if !ok {
		return nil, fmt.Errorf("unable to find instance %s", instanceName)
	}
	garageAccessCfg, ok := instanceAccessCfg.(GarageAccessConfig)
	if !ok {
		return nil, fmt.Errorf("unable to cast instance access cfg %s to garage access cfg", instanceName)
	}
	return &garageAccessCfg, nil
}

func (r *TestEnvironment) GetSeaweedFSAccessConfig(instanceName string) (*SeaweedFSAccessConfig, error) {
	instanceAccessCfg, ok := r.accessConfigs[instanceName]
	if !ok {
		return nil, fmt.Errorf("unable to find instance %s", instanceName)
	}
	seaweedFSAccessCfg, ok := instanceAccessCfg.(SeaweedFSAccessConfig)
	if !ok {
		return nil, fmt.Errorf("unable to cast instance access cfg %s to seaweedfs access cfg", instanceName)
	}
	return &seaweedFSAccessCfg, nil
}

func AsGarage(opts ...ComponentOption) ComponentCreationConfig {
	cfg := ComponentCreationConfig{
		InstantiateFunc: startGarageInstance,
		Container:       true,
	}
	for _, opt := range opts {
		opt.apply(&cfg)
	}
	return cfg
}

func AsSeaweedFS(opts ...ComponentOption) ComponentCreationConfig {
	cfg := ComponentCreationConfig{
		InstantiateFunc: startSeaweedFSInstance,
		Container:       true,
	}
	for _, opt := range opts {
		opt.apply(&cfg)
	}
	return cfg
}

func AsMinio(opts ...ComponentOption) ComponentCreationConfig {
	cfg := ComponentCreationConfig{
		InstantiateFunc: startMinioInstance,
		Container:       true,
	}
	for _, opt := range opts {
		opt.apply(&cfg)
	}
	return cfg
}

// AsVault starts Vault CE with a TLS listener and a KV v2 mount requiring check-and-set.
// The test certificate covers localhost and both loopback addresses. Run the
// Vault and OpenBao components with Docker ports published on the local host.
func AsVault(opts ...ComponentOption) ComponentCreationConfig {
	return vaultComponent(CVaultImage, CVaultCommand, opts...)
}

// AsOpenBao uses the same KV v2 configuration as AsVault.
func AsOpenBao(opts ...ComponentOption) ComponentCreationConfig {
	return vaultComponent(COpenBaoImage, COpenBaoCommand, opts...)
}

func vaultComponent(image, command string, opts ...ComponentOption) ComponentCreationConfig {
	cfg := ComponentCreationConfig{
		InstantiateFunc: func(ctx context.Context, env *TestEnvironment, name string, config *ComponentCreationConfig) error {
			return startVaultInstance(ctx, env, name, config, image, command)
		},
		Container: true,
	}
	for _, opt := range opts {
		opt.apply(&cfg)
	}
	return cfg
}

func AsRedis(opts ...ComponentOption) ComponentCreationConfig {
	cfg := ComponentCreationConfig{
		InstantiateFunc: startRedisInstance,
		Container:       true,
	}
	for _, opt := range opts {
		opt.apply(&cfg)
	}
	return cfg
}

func AsMiniRedis(opts ...ComponentOption) ComponentCreationConfig {
	cfg := ComponentCreationConfig{
		InstantiateFunc: startMiniRedisInstance,
	}
	for _, opt := range opts {
		opt.apply(&cfg)
	}
	return cfg
}

func AsGoFakeS3(opts ...ComponentOption) ComponentCreationConfig {
	cfg := ComponentCreationConfig{
		InstantiateFunc: startGoFakeS3instance,
	}
	for _, opt := range opts {
		opt.apply(&cfg)
	}
	return cfg
}

func AsKeystone(opts ...ComponentOption) ComponentCreationConfig {
	cfg := ComponentCreationConfig{
		InstantiateFunc: startKeystoneInstance,
		Container:       true,
	}
	for _, opt := range opts {
		opt.apply(&cfg)
	}
	return cfg
}

func AsSwift(keystoneInstance string, opts ...ComponentOption) ComponentCreationConfig {
	cfg := ComponentCreationConfig{
		Dependencies:    []string{keystoneInstance},
		InstantiateFunc: startSwiftInstance,
		Container:       true,
	}
	for _, opt := range opts {
		opt.apply(&cfg)
	}
	return cfg
}

func AsCeph(opts ...ComponentOption) ComponentCreationConfig {
	cfg := ComponentCreationConfig{
		InstantiateFunc: startCephInstance,
		Container:       true,
	}
	for _, opt := range opts {
		opt.apply(&cfg)
	}
	return cfg
}

func vlan(ctx context.Context) (*testcontainers.DockerNetwork, error) {
	vlan, err := network.New(ctx)
	if err != nil {
		return nil, fmt.Errorf("unable to create docker network: %w", err)
	}
	return vlan, nil
}

func instantiate(ctx context.Context, env *TestEnvironment, componentName string, componentConfig *ComponentCreationConfig) error {
	if _, ok := env.terminators[componentName]; ok {
		return nil
	}

	if componentConfig.Container && env.network == nil {
		vlan, err := vlan(ctx)
		if err != nil {
			return fmt.Errorf("unable to create env network: %w", err)
		}
		env.network = vlan
	}

	for _, dependencyName := range componentConfig.Dependencies {
		if _, ok := env.terminators[dependencyName]; ok {
			continue
		}

		dependencyConfig, ok := env.creationConfigs[dependencyName]
		if !ok {
			return fmt.Errorf("unable to find config for dependency %s", dependencyName)
		}

		if err := instantiate(ctx, env, dependencyName, &dependencyConfig); err != nil {
			return fmt.Errorf("unable to create dependency instance %s: %w", dependencyName, err)
		}
	}

	if err := componentConfig.InstantiateFunc(ctx, env, componentName, componentConfig); err != nil {
		return fmt.Errorf("unable to create instance: %w", err)
	}

	return nil
}

func startSwiftInstance(ctx context.Context, env *TestEnvironment, componentName string, componentConfig *ComponentCreationConfig) error {
	keystoneEnv, err := env.GetKeystoneAccessConfig(componentConfig.Dependencies[0])
	if err != nil {
		return fmt.Errorf("unable to get keystone env: %w", err)
	}

	providerClient, err := openstack.AuthenticatedClient(ctx, gophercloud.AuthOptions{
		IdentityEndpoint: keystoneIdentityEndpoint(keystoneEnv.Host.Local, keystoneEnv.ExternalPort.Forwarded),
		Username:         keystoneEnv.User,
		Password:         keystoneEnv.Password,
		DomainName:       CKeystoneAdminDomainName,
		TenantName:       CKeystoneAdminTenantName,
	})
	if err != nil {
		return fmt.Errorf("unable to create provider client: %w", err)
	}

	identityClient, err := openstack.NewIdentityV3(providerClient, gophercloud.EndpointOpts{})
	if err != nil {
		return fmt.Errorf("unable to create identity client: %w", err)
	}

	swiftUser, err := users.Create(ctx, identityClient, users.CreateOpts{
		Name:     CKeystoneSwiftUsername,
		Password: CKeystoneSwiftPassword,
		DomainID: keystoneEnv.DefaultDomain.ID,
	}).Extract()
	if err != nil {
		return fmt.Errorf("unable to create user: %w", err)
	}

	var adminRole *roles.Role
	err = roles.List(identityClient, roles.ListOpts{
		Name: CkeystoneAdminRoleName,
	}).EachPage(ctx, func(ctx context.Context, p pagination.Page) (bool, error) {
		roleList, err := roles.ExtractRoles(p)
		if err != nil {
			return false, fmt.Errorf("unable to extract roles: %w", err)
		}
		for _, role := range roleList {
			if role.Name == CkeystoneAdminRoleName {
				adminRole = &role
				return false, nil
			}
		}
		return true, nil
	})
	if err != nil {
		return fmt.Errorf("unable to list roles: %w", err)
	}
	if adminRole == nil {
		return errors.New("unable to find admin role")
	}

	if err := roles.Assign(ctx, identityClient, adminRole.ID, roles.AssignOpts{
		UserID:    swiftUser.ID,
		ProjectID: keystoneEnv.ServiceProject.ID,
	}).ExtractErr(); err != nil {
		return fmt.Errorf("unable to add user to admin role: %w", err)
	}

	swiftService, err := services.Create(ctx, identityClient, services.CreateOpts{
		Type: CKeystoneObjectStoreServiceType,
		Name: CKeystoneSwiftServiceName,
	}).Extract()
	if err != nil {
		return fmt.Errorf("unable to create swift service: %w", err)
	}

	operatorRole, err := roles.Create(ctx, identityClient, roles.CreateOpts{
		Name: CKeystoneSwiftOperatorRole,
	}).Extract()
	if err != nil {
		return fmt.Errorf("unable to create swift operator role: %w", err)
	}

	resellerRole, err := roles.Create(ctx, identityClient, roles.CreateOpts{
		Name: CKeystoneSwiftResellerRole,
	}).Extract()
	if err != nil {
		return fmt.Errorf("unable to create swift reseller role: %w", err)
	}

	swiftProxyConfig := SwiftProxyConfigTemplateValues{
		AuthHost:         keystoneEnv.Host.NAT,
		AdminAuthPort:    keystoneEnv.AdminPort.Exposed,
		ExternalAuthPort: keystoneEnv.ExternalPort.Exposed,
		AdminTenant:      keystoneEnv.ServiceProject.Name,
		AdminDomain:      keystoneEnv.DefaultDomain.ID,
		AdminUser:        swiftUser.Name,
		AdminPassword:    CKeystoneSwiftPassword,
		OperatorRole:     operatorRole.Name,
		ResellerRole:     resellerRole.Name,
	}

	swiftProxyTemplate, err := template.New("proxy-server.conf").Parse(proxyServerConf)
	if err != nil {
		return fmt.Errorf("unable to create swift proxy config template: %w", err)
	}

	templateBuffer := &bytes.Buffer{}

	if err := swiftProxyTemplate.Execute(templateBuffer, &swiftProxyConfig); err != nil {
		return fmt.Errorf("unable to create proxy config out of template: %w", err)
	}

	natPort := fmt.Sprintf(CNATPortTemplate, CSwiftPort)

	req := testcontainers.ContainerRequest{
		Image:      CSwiftImage,
		WaitingFor: wait.ForHTTP("/healthcheck").WithPort(natPort).WithStartupTimeout(5 * time.Minute),
		HostConfigModifier: func(hc *container.HostConfig) {
			// swift.common.utils.checksum opens an AF_ALG socket at import,
			// which the default seccomp profile denies.
			hc.SecurityOpt = []string{"seccomp=unconfined"}
		},
		ExposedPorts: []string{natPort},
		Networks:     []string{env.network.Name},
		Files: []testcontainers.ContainerFile{
			{
				Reader:            templateBuffer,
				ContainerFilePath: "/etc/swift/proxy-server.conf",
				FileMode:          0o777,
			},
		},
		LogConsumerCfg: &testcontainers.LogConsumerConfig{
			Opts:      []testcontainers.LogProductionOption{testcontainers.WithLogProductionTimeout(1 * time.Second)},
			Consumers: []testcontainers.LogConsumer{NewContainerLogConsumer(componentName, componentConfig.DisabledLogs)},
		},
	}

	container, err := env.startContainer(ctx, componentName, req)
	if err != nil {
		return fmt.Errorf("unable to start swift container: %w", err)
	}

	containerIP, err := container.ContainerIP(ctx)
	if err != nil {
		return fmt.Errorf("unable to get swift host: %w", err)
	}

	containerHost, err := container.Host(ctx)
	if err != nil {
		return fmt.Errorf("unable to get swift container host: %w", err)
	}

	forwardedPort, err := container.MappedPort(ctx, natPort)
	if err != nil {
		return fmt.Errorf("unable to get swift api forwarded port: %w", err)
	}

	_, err = endpoints.Create(ctx, identityClient, endpoints.CreateOpts{
		Name:         CKeystoneSwiftEndpointName,
		Availability: gophercloud.AvailabilityInternal,
		URL:          fmt.Sprintf(CKeystoneSwiftEndpointURLTemplate, containerHost, forwardedPort.Num()),
		ServiceID:    swiftService.ID,
	}).Extract()
	if err != nil {
		return fmt.Errorf("unable to create internal swift endpoint: %w", err)
	}

	_, err = endpoints.Create(ctx, identityClient, endpoints.CreateOpts{
		Name:         CKeystoneSwiftEndpointName,
		Availability: gophercloud.AvailabilityPublic,
		URL:          fmt.Sprintf(CKeystoneSwiftEndpointURLTemplate, containerHost, forwardedPort.Num()),
		ServiceID:    swiftService.ID,
	}).Extract()
	if err != nil {
		return fmt.Errorf("unable to create public swift endpoint: %w", err)
	}

	env.accessConfigs[componentName] = SwiftAccessConfig{
		Port: ContainerPort{
			Exposed:   CSwiftPort,
			Forwarded: int(forwardedPort.Num()),
		},
		Host: ContainerHost{
			NAT:   containerIP,
			Local: containerHost,
		},
		Keystone: StorageKeystoneAccessConfig{
			EndpointName: CKeystoneSwiftEndpointName,
			ServiceType:  CKeystoneObjectStoreServiceType,
			OperatorRole: operatorRole,
			ResellerRole: resellerRole,
		},
	}

	return nil
}

func startKeystoneInstance(ctx context.Context, env *TestEnvironment, componentName string, componentConfig *ComponentCreationConfig) error {
	adminNATPort := fmt.Sprintf(CNATPortTemplate, CKeystoneAdminPort)
	externalNATPort := fmt.Sprintf(CNATPortTemplate, CKeystoneExternalPort)

	req := testcontainers.ContainerRequest{
		Image:      CKeystoneImage,
		WaitingFor: wait.ForHTTP("/v3").WithPort(externalNATPort),
		Env: map[string]string{
			"ADMIN_TENANT_NAME": CKeystoneAdminTenantName,
			"ADMIN_USERNAME":    CKeystoneAdminUsername,
			"ADMIN_PASSWORD":    CKeystoneAdminPassword,
		},
		ExposedPorts: []string{
			adminNATPort,
			externalNATPort,
		},
		Networks: []string{env.network.Name},
		LogConsumerCfg: &testcontainers.LogConsumerConfig{
			Opts:      []testcontainers.LogProductionOption{testcontainers.WithLogProductionTimeout(1 * time.Second)},
			Consumers: []testcontainers.LogConsumer{NewContainerLogConsumer(componentName, componentConfig.DisabledLogs)},
		},
	}

	container, err := env.startContainer(ctx, componentName, req)
	if err != nil {
		return fmt.Errorf("unable to start keystone container: %w", err)
	}

	containerIP, err := container.ContainerIP(ctx)
	if err != nil {
		return fmt.Errorf("unable to get keystone host: %w", err)
	}

	containerHost, err := container.Host(ctx)
	if err != nil {
		return fmt.Errorf("unable to get keystone container host: %w", err)
	}

	adminForwardedPort, err := container.MappedPort(ctx, adminNATPort)
	if err != nil {
		return fmt.Errorf("unable to get keystone api forwarded port: %w", err)
	}

	externalForwardedPort, err := container.MappedPort(ctx, externalNATPort)
	if err != nil {
		return fmt.Errorf("unable to get keystone api forwarded port: %w", err)
	}

	providerClient, err := openstack.AuthenticatedClient(ctx, gophercloud.AuthOptions{
		IdentityEndpoint: keystoneIdentityEndpoint(containerHost, int(externalForwardedPort.Num())),
		Username:         CKeystoneAdminUsername,
		Password:         CKeystoneAdminPassword,
		DomainName:       CKeystoneAdminDomainName,
		TenantName:       CKeystoneAdminTenantName,
	})
	if err != nil {
		return fmt.Errorf("unable to create provider client: %w", err)
	}

	identityClient, err := openstack.NewIdentityV3(providerClient, gophercloud.EndpointOpts{})
	if err != nil {
		return fmt.Errorf("unable to create identity client: %w", err)
	}

	var defaultDomain *domains.Domain
	err = domains.List(identityClient, domains.ListOpts{
		Name: CKeystoneAdminDomainName,
	}).EachPage(ctx, func(ctx context.Context, p pagination.Page) (bool, error) {
		domainList, err := domains.ExtractDomains(p)
		if err != nil {
			return false, fmt.Errorf("unable to extract domains: %w", err)
		}
		for _, domain := range domainList {
			if domain.Name == CKeystoneAdminDomainName {
				defaultDomain = &domain
				return false, nil
			}
		}
		return true, nil
	})
	if err != nil {
		return fmt.Errorf("unable to list roles: %w", err)
	}
	if defaultDomain == nil {
		return errors.New("unable to find admin domain")
	}

	serviceProject, err := projects.Create(ctx, identityClient, projects.CreateOpts{
		DomainID: defaultDomain.ID,
		Name:     CKeystoneServiceProjectName,
	}).Extract()
	if err != nil {
		return fmt.Errorf("unable to create project: %w", err)
	}

	env.accessConfigs[componentName] = KeystoneAccessConfig{
		AdminPort: ContainerPort{
			Exposed:   CKeystoneAdminPort,
			Forwarded: int(adminForwardedPort.Num()),
		},
		ExternalPort: ContainerPort{
			Exposed:   CKeystoneExternalPort,
			Forwarded: int(externalForwardedPort.Num()),
		},
		Host: ContainerHost{
			NAT:   containerIP,
			Local: containerHost,
		},
		User:           CKeystoneAdminUsername,
		Password:       CKeystoneAdminPassword,
		DefaultDomain:  defaultDomain,
		TenantName:     CKeystoneAdminTenantName,
		ServiceProject: serviceProject,
	}

	return nil
}

type vaultCertificates struct {
	ca     []byte
	server []byte
	key    []byte
}

func newVaultCertificates() (*vaultCertificates, error) {
	now := time.Now()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("unable to generate CA key: %w", err)
	}

	ca := &x509.Certificate{
		SerialNumber:          big.NewInt(CVaultCASerial),
		Subject:               pkix.Name{CommonName: "Chorus Vault test CA"},
		NotBefore:             now.Add(-CVaultCertClockSkew),
		NotAfter:              now.Add(CVaultCertValidity),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}

	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, &caKey.PublicKey, caKey)
	if err != nil {
		return nil, fmt.Errorf("unable to create CA certificate: %w", err)
	}

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("unable to generate server key: %w", err)
	}

	cert := &x509.Certificate{
		SerialNumber: big.NewInt(CVaultServerSerial),
		Subject:      pkix.Name{CommonName: "Chorus Vault server"},
		NotBefore:    ca.NotBefore,
		NotAfter:     ca.NotAfter,
		DNSNames:     []string{"localhost"},
		IPAddresses: []net.IP{
			net.IPv4(127, 0, 0, 1),
			net.IPv6loopback,
		},
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}

	certDER, err := x509.CreateCertificate(rand.Reader, cert, ca, &key.PublicKey, caKey)
	if err != nil {
		return nil, fmt.Errorf("unable to create server certificate: %w", err)
	}

	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, fmt.Errorf("unable to marshal server key: %w", err)
	}

	return &vaultCertificates{
		ca: pem.EncodeToMemory(&pem.Block{
			Type:  "CERTIFICATE",
			Bytes: caDER,
		}),
		server: pem.EncodeToMemory(&pem.Block{
			Type:  "CERTIFICATE",
			Bytes: certDER,
		}),
		key: pem.EncodeToMemory(&pem.Block{
			Type:  "PRIVATE KEY",
			Bytes: keyDER,
		}),
	}, nil
}

func (cfg *VaultAccessConfig) Address() string {
	address := url.URL{
		Scheme: "https",
		Host:   cfg.Host.LocalAddress(cfg.Port),
	}
	return address.String()
}

func (cfg *VaultAccessConfig) tlsConfig() (*tls.Config, error) {
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(cfg.CAPEM) {
		return nil, errors.New("invalid Vault CA certificate")
	}

	return &tls.Config{
		RootCAs:    roots,
		MinVersion: tls.VersionTLS12,
	}, nil
}

// Client creates an independent SDK client for the caller's chosen identity.
func (cfg *VaultAccessConfig) Client(token string) (*vaultapi.Client, error) {
	tlsConfig, err := cfg.tlsConfig()
	if err != nil {
		return nil, err
	}

	// NewConfig ignores VAULT_* and BAO_* from the developer's environment.
	config := vaultapi.NewConfig()
	config.Address = cfg.Address()
	config.Timeout = CVaultRequestTimeout
	config.MaxRetries = 0
	config.DisableRedirects = true

	config.HttpClient.Timeout = CVaultRequestTimeout
	config.HttpClient.Transport = &http.Transport{
		TLSClientConfig:   tlsConfig,
		DisableKeepAlives: true,
	}

	client, err := vaultapi.NewClient(config)
	if err != nil {
		return nil, fmt.Errorf("unable to create Vault client: %w", err)
	}

	client.SetToken(token)
	return client.WithResponseCallbacks(limitVaultResponse), nil
}

func limitVaultResponse(resp *vaultapi.Response) {
	// The SDK buffers error bodies before returning them to the caller.
	resp.Body = http.MaxBytesReader(nil, resp.Body, CVaultBodyLimit)
}

type vaultKVConfig struct {
	CASRequired bool `json:"cas_required"`
}

// Each bootstrap or policy installation gets its own sequence of SDK calls.
// The SDK treats all 2xx and 3xx statuses as success and hides the HTTP result.
type vaultSetupClient struct {
	client *vaultapi.Client
	status int
}

func newVaultSetupClient(client *vaultapi.Client) *vaultSetupClient {
	setup := new(vaultSetupClient)
	setup.client = client.WithResponseCallbacks(limitVaultResponse, func(resp *vaultapi.Response) {
		setup.status = resp.StatusCode
	})

	return setup
}

func (setup *vaultSetupClient) checkResponse(expected int, err error) error {
	status := setup.status
	setup.status = 0

	if status == 0 && err != nil {
		return err
	}
	if status != expected {
		return fmt.Errorf("unexpected Vault HTTP status %d, expected %d", status, expected)
	}

	// Even a successful HTTP response can surface provider text in an SDK
	// decoding error. Keep transport and cancellation errors inspectable.
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if _, ok := errors.AsType[net.Error](err); ok {
		return err
	}

	return fmt.Errorf("invalid Vault response for HTTP status %d", status)
}

func (setup *vaultSetupClient) initialize(ctx context.Context) (string, error) {
	// Each test server has a single node and a single unseal share.
	sys := setup.client.Sys()
	initialized, err := sys.InitWithContext(ctx, &vaultapi.InitRequest{
		SecretShares:    CVaultUnsealShares,
		SecretThreshold: CVaultUnsealShares,
	})
	if err := setup.checkResponse(http.StatusOK, err); err != nil {
		return "", fmt.Errorf("unable to initialize Vault: %w", err)
	}

	if initialized.RootToken == "" || len(initialized.KeysB64) != CVaultUnsealShares {
		return "", errors.New("invalid Vault initialization response")
	}

	state, err := sys.UnsealWithContext(ctx, initialized.KeysB64[0])
	if err := setup.checkResponse(http.StatusOK, err); err != nil {
		return "", fmt.Errorf("unable to unseal Vault: %w", err)
	}

	if state.Sealed {
		return "", errors.New("vault server is still sealed")
	}

	setup.client.SetToken(initialized.RootToken)
	mount := &vaultapi.MountInput{Type: CVaultEngine}
	err = sys.MountWithContext(ctx, CVaultMount, mount)
	if err := setup.checkResponse(http.StatusNoContent, err); err != nil {
		return "", fmt.Errorf("unable to mount KV v2 at %q: %w", CVaultMount, err)
	}

	if err := setup.requireCheckAndSet(ctx); err != nil {
		return "", err
	}

	return initialized.RootToken, nil
}

func (setup *vaultSetupClient) requireCheckAndSet(ctx context.Context) error {
	body, err := json.Marshal(vaultKVConfig{CASRequired: true})
	if err != nil {
		return fmt.Errorf("unable to encode Vault KV settings: %w", err)
	}

	// WriteBytes can return a nil result for other statuses. Only 204
	// confirms that the mount accepted the check-and-set requirement.
	configPath := path.Join(CVaultMount, "config")
	_, err = setup.client.Logical().WriteBytesWithContext(ctx, configPath, body)
	if err := setup.checkResponse(http.StatusNoContent, err); err != nil {
		return fmt.Errorf("unable to require check-and-set at %q: %w", CVaultMount, err)
	}

	return nil
}

// VaultPolicy grants an isolated test identity access to specific KV paths.
type VaultPolicy struct {
	Name  string
	rules []vaultRule
}

type vaultRule struct {
	path         string
	capabilities []string
}

func (p *VaultPolicy) Grant(path string, capabilities ...string) {
	// CreateToken serializes the grants later, after the caller may have reused its slice.
	p.rules = append(p.rules, vaultRule{
		path:         path,
		capabilities: slices.Clone(capabilities),
	})
}

func (p *VaultPolicy) CreateToken(ctx context.Context, admin *vaultapi.Client) (string, error) {
	var rules strings.Builder
	for _, rule := range p.rules {
		capabilities, err := json.Marshal(rule.capabilities)
		if err != nil {
			return "", fmt.Errorf("unable to encode Vault policy %q: %w", p.Name, err)
		}

		fmt.Fprintf(&rules, "path %q { capabilities = %s }\n", rule.path, capabilities)
	}

	setup := newVaultSetupClient(admin)
	err := setup.client.Sys().PutPolicyWithContext(ctx, p.Name, rules.String())
	if err := setup.checkResponse(http.StatusNoContent, err); err != nil {
		return "", fmt.Errorf("unable to install Vault policy %q: %w", p.Name, err)
	}

	token, err := setup.client.Auth().Token().CreateWithContext(ctx, &vaultapi.TokenCreateRequest{
		Policies:        []string{p.Name},
		NoDefaultPolicy: true,
		TTL:             CVaultTokenTTL.String(),
	})
	if err := setup.checkResponse(http.StatusOK, err); err != nil {
		return "", fmt.Errorf("unable to issue a token for Vault policy %q: %w", p.Name, err)
	}

	if token == nil || token.Auth == nil || token.Auth.ClientToken == "" {
		return "", fmt.Errorf("vault returned an empty token for policy %q", p.Name)
	}

	return token.Auth.ClientToken, nil
}

func vaultContainerFiles(certs *vaultCertificates) ([]testcontainers.ContainerFile, error) {
	config, err := template.New(CVaultConfigPath).Parse(vaultConf)
	if err != nil {
		return nil, fmt.Errorf("unable to parse Vault config template: %w", err)
	}

	var content bytes.Buffer
	if err := config.Execute(&content, VaultConfigTemplateValues{
		Port:            CVaultPort,
		CertificatePath: CVaultCertificatePath,
		KeyPath:         CVaultKeyPath,
	}); err != nil {
		return nil, fmt.Errorf("unable to render Vault config: %w", err)
	}

	return []testcontainers.ContainerFile{
		{
			Reader:            &content,
			ContainerFilePath: CVaultConfigPath,
			FileMode:          CVaultContainerFileMode,
		},
		{
			Reader:            bytes.NewReader(certs.server),
			ContainerFilePath: CVaultCertificatePath,
			FileMode:          CVaultContainerFileMode,
		},
		{
			Reader:            bytes.NewReader(certs.key),
			ContainerFilePath: CVaultKeyPath,
			FileMode:          CVaultContainerFileMode,
		},
	}, nil
}

func startVaultInstance(
	ctx context.Context, env *TestEnvironment, componentName string, componentConfig *ComponentCreationConfig, image, command string,
) error {
	ctx, cancel := context.WithTimeout(ctx, CVaultStartupTimeout)
	defer cancel()

	certs, err := newVaultCertificates()
	if err != nil {
		return err
	}

	files, err := vaultContainerFiles(certs)
	if err != nil {
		return err
	}

	cfg := VaultAccessConfig{CAPEM: certs.ca}
	tlsConfig, err := cfg.tlsConfig()
	if err != nil {
		return err
	}

	natPort := fmt.Sprintf(CNATPortTemplate, CVaultPort)

	req := testcontainers.ContainerRequest{
		Image:      image,
		Entrypoint: []string{command},
		Cmd: []string{
			"server",
			"-config",
			CVaultConfigPath,
		},
		Files:        files,
		ExposedPorts: []string{natPort},
		Networks:     []string{env.network.Name},
		LogConsumerCfg: &testcontainers.LogConsumerConfig{
			Opts:      []testcontainers.LogProductionOption{testcontainers.WithLogProductionTimeout(CVaultLogTimeout)},
			Consumers: []testcontainers.LogConsumer{NewContainerLogConsumer(componentName, componentConfig.DisabledLogs)},
		},
		// A new server reports HTTP 501 until we initialize it below.
		WaitingFor: wait.ForHTTP("/v1/sys/health").
			WithPort(natPort).
			WithTLS(true, tlsConfig).
			WithStatusCodeMatcher(func(code int) bool { return code == http.StatusNotImplemented }),
	}
	if image == CVaultImage {
		// Avoid anonymous volumes for the directories declared by the Vault image.
		req.Tmpfs = map[string]string{
			"/vault/file": "rw",
			"/vault/logs": "rw",
		}
	}

	instance, err := env.startContainer(ctx, componentName, req)
	if err != nil {
		return fmt.Errorf("unable to start %s container: %w", command, err)
	}

	ip, err := instance.ContainerIP(ctx)
	if err != nil {
		return fmt.Errorf("unable to get %s container IP: %w", command, err)
	}

	host, err := instance.Host(ctx)
	if err != nil {
		return fmt.Errorf("unable to get %s container host: %w", command, err)
	}

	port, err := instance.MappedPort(ctx, natPort)
	if err != nil {
		return fmt.Errorf("unable to get %s forwarded port: %w", command, err)
	}

	cfg.Host = ContainerHost{
		NAT:   ip,
		Local: host,
	}
	cfg.Port = ContainerPort{
		Exposed:   CVaultPort,
		Forwarded: int(port.Num()),
	}

	bootstrap, err := cfg.Client("")
	if err != nil {
		return err
	}

	setup := newVaultSetupClient(bootstrap)
	cfg.RootToken, err = setup.initialize(ctx)
	if err != nil {
		return fmt.Errorf("unable to prepare %s for credential tests: %w", command, err)
	}

	env.accessConfigs[componentName] = cfg
	return nil
}

func startRedisInstance(ctx context.Context, env *TestEnvironment, componentName string, componentConfig *ComponentCreationConfig) error {
	natPort := fmt.Sprintf(CNATPortTemplate, CRedisPort)

	req := testcontainers.ContainerRequest{
		Image: CRedisImage,
		Cmd: []string{
			"redis-server",
			"--save",
			"\"\"",
			"--appendonly",
			"no",
			"--requirepass",
			CRedisPassword,
		},
		WaitingFor: wait.ForAll(
			wait.ForExec([]string{
				"redis-cli",
				"-a",
				CRedisPassword,
				"ping",
			}),
			wait.ForListeningPort(natPort),
		),
		ExposedPorts: []string{natPort},
		Networks:     []string{env.network.Name},
		LogConsumerCfg: &testcontainers.LogConsumerConfig{
			Opts:      []testcontainers.LogProductionOption{testcontainers.WithLogProductionTimeout(1 * time.Second)},
			Consumers: []testcontainers.LogConsumer{NewContainerLogConsumer(componentName, componentConfig.DisabledLogs)},
		},
	}

	container, err := env.startContainer(ctx, componentName, req)
	if err != nil {
		return fmt.Errorf("unable to start redis container: %w", err)
	}

	containerIP, err := container.ContainerIP(ctx)
	if err != nil {
		return fmt.Errorf("unable to get redis host: %w", err)
	}

	containerHost, err := container.Host(ctx)
	if err != nil {
		return fmt.Errorf("unable to get redis container host: %w", err)
	}

	forwardedPort, err := container.MappedPort(ctx, natPort)
	if err != nil {
		return fmt.Errorf("unable to get redis api forwarded port: %w", err)
	}

	env.accessConfigs[componentName] = RedisAccessConfig{
		Port: ContainerPort{
			Exposed:   CRedisPort,
			Forwarded: int(forwardedPort.Num()),
		},
		Host: ContainerHost{
			NAT:   containerIP,
			Local: containerHost,
		},
		Password: CRedisPassword,
	}

	return nil
}

func startMiniRedisInstance(ctx context.Context, env *TestEnvironment, componentName string, componentConfig *ComponentCreationConfig) error {
	miniRedis := miniredis.NewMiniRedis()
	miniRedis.RequireAuth(CRedisPassword)

	if err := miniRedis.Start(); err != nil {
		return fmt.Errorf("unable to start miniredis: %w", err)
	}

	go func() {
		<-ctx.Done()
		miniRedis.Close()
	}()

	portString := miniRedis.Port()
	port, err := strconv.Atoi(portString)
	if err != nil {
		return fmt.Errorf("unable to convert port string %s to int: %w", portString, err)
	}

	host := miniRedis.Host()

	env.accessConfigs[componentName] = MiniRedisAccessConfig{
		Port:     port,
		Host:     host,
		Password: CRedisPassword,
	}

	env.terminators[componentName] = func(ctx context.Context) error {
		miniRedis.Close()
		return nil
	}

	return nil
}

func startGoFakeS3instance(ctx context.Context, env *TestEnvironment, componentName string, componentConfig *ComponentCreationConfig) error {
	fakeS3Backend := s3mem.New()
	fakeS3 := gofakes3.New(fakeS3Backend)
	fakeS3Server := httptest.NewServer(fakeS3.Server())
	url, err := url.Parse(fakeS3Server.URL)
	if err != nil {
		return fmt.Errorf("unable to parse fake s3 url: %w", err)
	}

	portString := url.Port()
	port, err := strconv.Atoi(portString)
	if err != nil {
		return fmt.Errorf("unable to convert port string %s to int: %w", portString, err)
	}

	env.accessConfigs[componentName] = GoFakeS3AccessConfig{
		Port:        port,
		Host:        url.Host,
		AccessToken: CGoFakeS3EC2AccessToken,
		SecretToken: CGoFakeS3EC2SecretToken,
	}

	env.terminators[componentName] = func(ctx context.Context) error {
		fakeS3Server.Close()
		return nil
	}

	return nil
}

func startMinioInstance(ctx context.Context, env *TestEnvironment, componentName string, componentConfig *ComponentCreationConfig) error {
	s3NATPort := fmt.Sprintf(CNATPortTemplate, CMinioS3Port)
	managementNATPort := fmt.Sprintf(CNATPortTemplate, CMinioManagementPort)

	minioEnv := map[string]string{
		"MINIO_ROOT_USER":     CMinioUsername,
		"MINIO_ROOT_PASSWORD": CMinioPassword,
	}
	if componentConfig.Region != "" {
		minioEnv["MINIO_SITE_REGION"] = componentConfig.Region
	}
	if componentConfig.MinioKMSKeyID != "" {
		minioEnv["MINIO_KMS_SECRET_KEY"] = componentConfig.MinioKMSKeyID + ":" + CMinioKMSKey
	}

	req := testcontainers.ContainerRequest{
		Image:      CMinioImage,
		WaitingFor: wait.ForHTTP("/minio/health/live").WithPort(s3NATPort),
		Cmd: []string{
			"server",
			"/data",
			"--address",
			net.JoinHostPort("", strconv.Itoa(CMinioS3Port)),
			"--console-address",
			net.JoinHostPort("", strconv.Itoa(CMinioManagementPort)),
		},
		Env: minioEnv,
		ExposedPorts: []string{
			s3NATPort,
			managementNATPort,
		},
		Networks: []string{env.network.Name},
		LogConsumerCfg: &testcontainers.LogConsumerConfig{
			Opts:      []testcontainers.LogProductionOption{testcontainers.WithLogProductionTimeout(1 * time.Second)},
			Consumers: []testcontainers.LogConsumer{NewContainerLogConsumer(componentName, componentConfig.DisabledLogs)},
		},
	}

	container, err := env.startContainer(ctx, componentName, req)
	if err != nil {
		return fmt.Errorf("unable to start minio container: %w", err)
	}

	containerIP, err := container.ContainerIP(ctx)
	if err != nil {
		return fmt.Errorf("unable to get minio host: %w", err)
	}

	containerHost, err := container.Host(ctx)
	if err != nil {
		return fmt.Errorf("unable to get minio container host: %w", err)
	}

	s3ForwardedPort, err := container.MappedPort(ctx, s3NATPort)
	if err != nil {
		return fmt.Errorf("unable to get minio api forwarded port: %w", err)
	}

	managementForwardedPort, err := container.MappedPort(ctx, managementNATPort)
	if err != nil {
		return fmt.Errorf("unable to get minio management port: %w", err)
	}

	env.accessConfigs[componentName] = MinioAccessConfig{
		Host: ContainerHost{
			NAT:   containerIP,
			Local: containerHost,
		},
		S3Port: ContainerPort{
			Exposed:   CMinioS3Port,
			Forwarded: int(s3ForwardedPort.Num()),
		},
		ManagementPort: ContainerPort{
			Exposed:   CMinioManagementPort,
			Forwarded: int(managementForwardedPort.Num()),
		},
		User:     CMinioUsername,
		Password: CMinioPassword,
	}

	return nil
}

// The v1 SDK matches the admin endpoints exposed by the pinned Garage image.
func configureGarage(ctx context.Context, address string) error {
	config := garage.NewConfiguration()
	config.Host = address
	config.Scheme = "http"

	client := garage.NewAPIClient(config)
	ctx = context.WithValue(ctx, garage.ContextAccessToken, CGarageAdminToken)

	status, _, err := client.NodesApi.GetNodes(ctx).Execute()
	if err != nil {
		return fmt.Errorf("unable to get Garage status: %w", err)
	}
	node := status.GetNode()
	if node == "" {
		return errors.New("missing node ID in Garage status")
	}

	role := garage.NodeRoleUpdate{
		Id:   node,
		Zone: CGarageZone,
		Tags: []string{},
	}
	role.SetCapacity(CGarageCapacityBytes)

	roles := []garage.NodeRoleChange{garage.NodeRoleUpdateAsNodeRoleChange(&role)}
	if _, _, err := client.LayoutApi.AddLayout(ctx).NodeRoleChange(roles).Execute(); err != nil {
		return fmt.Errorf("unable to stage Garage layout: %w", err)
	}

	layout := garage.LayoutVersion{Version: CGarageLayoutVersion}
	if _, _, err := client.LayoutApi.ApplyLayout(ctx).LayoutVersion(layout).Execute(); err != nil {
		return fmt.Errorf("unable to apply Garage layout: %w", err)
	}

	key := garage.ImportKeyRequest{
		AccessKeyId:     CGarageAccessToken,
		SecretAccessKey: CGarageSecretToken,
	}
	key.SetName(CGarageKeyName)
	if _, _, err := client.KeyApi.ImportKey(ctx).ImportKeyRequest(key).Execute(); err != nil {
		return fmt.Errorf("unable to import Garage key: %w", err)
	}

	permissions := garage.UpdateKeyRequest{
		Allow: &garage.UpdateKeyRequestAllow{CreateBucket: garage.PtrBool(true)},
	}
	if _, _, err := client.KeyApi.UpdateKey(ctx).Id(key.AccessKeyId).UpdateKeyRequest(permissions).Execute(); err != nil {
		return fmt.Errorf("unable to allow the Garage key to create buckets: %w", err)
	}

	return waitForGarageStorage(ctx, client, time.Minute)
}

func waitForGarageStorage(ctx context.Context, client *garage.APIClient, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var lastErr error
	for ctx.Err() == nil {
		health, _, err := client.NodesApi.GetHealth(ctx).Execute()
		lastErr = err
		if err == nil {
			if health.GetStorageNodesOk() > 0 {
				return nil
			}
			lastErr = errors.New("no storage node is ready yet")
		}

		select {
		case <-ctx.Done():
		case <-time.After(CGarageHealthInterval):
		}
	}

	return fmt.Errorf("garage storage did not become ready: %w", errors.Join(ctx.Err(), lastErr))
}

func s3GatewayReady(port string, timeout time.Duration) wait.Strategy {
	return wait.ForHTTP("/").
		WithPort(port).
		WithStatusCodeMatcher(func(status int) bool { return status < http.StatusInternalServerError }).
		WithStartupTimeout(timeout)
}

func startGarageInstance(ctx context.Context, env *TestEnvironment, componentName string, componentConfig *ComponentCreationConfig) error {
	s3NATPort := fmt.Sprintf(CNATPortTemplate, CGarageS3Port)
	adminNATPort := fmt.Sprintf(CNATPortTemplate, CGarageAdminPort)
	rpcNATPort := fmt.Sprintf(CNATPortTemplate, CGarageRPCPort)

	garageTemplate, err := template.New("garage.toml").Parse(garageConf)
	if err != nil {
		return fmt.Errorf("unable to parse garage config template: %w", err)
	}

	templateBuffer := &bytes.Buffer{}
	if err := garageTemplate.Execute(templateBuffer, &GarageConfigTemplateValues{
		RPCSecret:         CGarageRPCSecret,
		AdminToken:        CGarageAdminToken,
		Region:            CGarageRegion,
		ReplicationFactor: CGarageReplicationFactor,
		RPCPort:           CGarageRPCPort,
		S3Port:            CGarageS3Port,
		AdminPort:         CGarageAdminPort,
	}); err != nil {
		return fmt.Errorf("unable to render garage config: %w", err)
	}

	req := testcontainers.ContainerRequest{
		Image:           CGarageImage,
		WaitingFor:      wait.ForHTTP("/health").WithPort(adminNATPort).WithStartupTimeout(2 * time.Minute),
		HostAccessPorts: append([]int{CGarageS3Port}, componentConfig.HostAccessPorts...),
		ExposedPorts: []string{
			s3NATPort,
			adminNATPort,
			rpcNATPort,
		},
		Networks: []string{env.network.Name},
		Files: []testcontainers.ContainerFile{
			{
				Reader:            templateBuffer,
				ContainerFilePath: CGarageConfigPath,
				FileMode:          0o644,
			},
		},
		LogConsumerCfg: &testcontainers.LogConsumerConfig{
			Opts:      []testcontainers.LogProductionOption{testcontainers.WithLogProductionTimeout(1 * time.Second)},
			Consumers: []testcontainers.LogConsumer{NewContainerLogConsumer(componentName, componentConfig.DisabledLogs)},
		},
	}

	container, err := env.startContainer(ctx, componentName, req)
	if err != nil {
		return fmt.Errorf("unable to start garage container: %w", err)
	}

	containerIP, err := container.ContainerIP(ctx)
	if err != nil {
		return fmt.Errorf("unable to get garage container ip: %w", err)
	}

	containerHost, err := container.Host(ctx)
	if err != nil {
		return fmt.Errorf("unable to get garage container host: %w", err)
	}

	s3ForwardedPort, err := container.MappedPort(ctx, s3NATPort)
	if err != nil {
		return fmt.Errorf("unable to get garage s3 forwarded port: %w", err)
	}

	adminForwardedPort, err := container.MappedPort(ctx, adminNATPort)
	if err != nil {
		return fmt.Errorf("unable to get garage admin forwarded port: %w", err)
	}

	adminAddress := net.JoinHostPort(containerHost, strconv.Itoa(int(adminForwardedPort.Num())))
	if err := configureGarage(ctx, adminAddress); err != nil {
		return err
	}

	env.accessConfigs[componentName] = GarageAccessConfig{
		Host: ContainerHost{
			NAT:   containerIP,
			Local: containerHost,
		},
		S3Port: ContainerPort{
			Exposed:   CGarageS3Port,
			Forwarded: int(s3ForwardedPort.Num()),
		},
		AdminPort: ContainerPort{
			Exposed:   CGarageAdminPort,
			Forwarded: int(adminForwardedPort.Num()),
		},
		Region:      CGarageRegion,
		AccessToken: CGarageAccessToken,
		SecretToken: CGarageSecretToken,
		AdminToken:  CGarageAdminToken,
	}

	return nil
}

func startSeaweedFSInstance(ctx context.Context, env *TestEnvironment, componentName string, componentConfig *ComponentCreationConfig) error {
	s3NATPort := fmt.Sprintf(CNATPortTemplate, CSeaweedFSS3Port)
	masterNATPort := fmt.Sprintf(CNATPortTemplate, CSeaweedFSMasterPort)
	filerNATPort := fmt.Sprintf(CNATPortTemplate, CSeaweedFSFilerPort)

	seaweedFSTemplate, err := template.New("seaweedfs-s3.json").Parse(seaweedFSS3Conf)
	if err != nil {
		return fmt.Errorf("unable to parse seaweedfs s3 config template: %w", err)
	}

	templateBuffer := &bytes.Buffer{}
	if err := seaweedFSTemplate.Execute(templateBuffer, &SeaweedFSS3ConfigTemplateValues{
		Name:        CSeaweedFSIdentityName,
		AccessToken: CSeaweedFSAccessToken,
		SecretToken: CSeaweedFSSecretToken,
	}); err != nil {
		return fmt.Errorf("unable to render seaweedfs s3 config: %w", err)
	}

	req := testcontainers.ContainerRequest{
		Image: CSeaweedFSImage,
		Cmd: []string{
			"server",
			"-dir=/data",
			"-master.volumeSizeLimitMB=64",
			"-s3",
			fmt.Sprintf("-s3.port=%d", CSeaweedFSS3Port),
			fmt.Sprintf("-s3.config=%s", CSeaweedFSS3ConfigPath),
		},
		WaitingFor:      s3GatewayReady(s3NATPort, 2*time.Minute),
		HostAccessPorts: append([]int{CSeaweedFSS3Port}, componentConfig.HostAccessPorts...),
		ExposedPorts: []string{
			s3NATPort,
			masterNATPort,
			filerNATPort,
		},
		Networks: []string{env.network.Name},
		Files: []testcontainers.ContainerFile{
			{
				Reader:            templateBuffer,
				ContainerFilePath: CSeaweedFSS3ConfigPath,
				FileMode:          0o644,
			},
		},
		LogConsumerCfg: &testcontainers.LogConsumerConfig{
			Opts:      []testcontainers.LogProductionOption{testcontainers.WithLogProductionTimeout(1 * time.Second)},
			Consumers: []testcontainers.LogConsumer{NewContainerLogConsumer(componentName, componentConfig.DisabledLogs)},
		},
	}

	container, err := env.startContainer(ctx, componentName, req)
	if err != nil {
		return fmt.Errorf("unable to start seaweedfs container: %w", err)
	}

	containerIP, err := container.ContainerIP(ctx)
	if err != nil {
		return fmt.Errorf("unable to get seaweedfs container ip: %w", err)
	}

	containerHost, err := container.Host(ctx)
	if err != nil {
		return fmt.Errorf("unable to get seaweedfs container host: %w", err)
	}

	s3ForwardedPort, err := container.MappedPort(ctx, s3NATPort)
	if err != nil {
		return fmt.Errorf("unable to get seaweedfs s3 forwarded port: %w", err)
	}

	masterForwardedPort, err := container.MappedPort(ctx, masterNATPort)
	if err != nil {
		return fmt.Errorf("unable to get seaweedfs master forwarded port: %w", err)
	}

	env.accessConfigs[componentName] = SeaweedFSAccessConfig{
		Host: ContainerHost{
			NAT:   containerIP,
			Local: containerHost,
		},
		S3Port: ContainerPort{
			Exposed:   CSeaweedFSS3Port,
			Forwarded: int(s3ForwardedPort.Num()),
		},
		MasterPort: ContainerPort{
			Exposed:   CSeaweedFSMasterPort,
			Forwarded: int(masterForwardedPort.Num()),
		},
		AccessToken: CSeaweedFSAccessToken,
		SecretToken: CSeaweedFSSecretToken,
	}

	return nil
}

func createCephSystemUser(ctx context.Context, instance testcontainers.Container) error {
	command := []string{
		"radosgw-admin",
		"user",
		"create",
		"--uid",
		CCephSystemUserUID,
		"--display-name",
		CCephSystemUserDisplayName,
		"--access-key",
		CCephSystemUserAccessToken,
		"--secret-key",
		CCephSystemUserSecretToken,
		"--system",
	}

	code, _, err := instance.Exec(ctx, command)
	if err != nil {
		return fmt.Errorf("unable to create Ceph system user: %w", err)
	}

	if code != 0 {
		// The command's output may contain the user's credentials.
		return fmt.Errorf("unable to create Ceph system user, radosgw-admin exited with code %d", code)
	}

	return nil
}

func startCephInstance(ctx context.Context, env *TestEnvironment, componentName string, componentConfig *ComponentCreationConfig) error {
	withKeystone := len(componentConfig.Dependencies) != 0 && componentConfig.RGWVault == nil
	if withKeystone {
		return startCephInstanceWithKeystone(ctx, env, componentName, componentConfig)
	} else {
		return startStandaloneCephInstance(ctx, env, componentName, componentConfig)
	}
}

func startCephInstanceWithKeystone(ctx context.Context, env *TestEnvironment, componentName string, componentConfig *ComponentCreationConfig) error {
	keystoneEnv, err := env.GetKeystoneAccessConfig(componentConfig.Dependencies[0])
	if err != nil {
		return fmt.Errorf("unable to get keystone env: %w", err)
	}

	providerClient, err := openstack.AuthenticatedClient(ctx, gophercloud.AuthOptions{
		IdentityEndpoint: keystoneIdentityEndpoint(keystoneEnv.Host.Local, keystoneEnv.ExternalPort.Forwarded),
		Username:         keystoneEnv.User,
		Password:         keystoneEnv.Password,
		DomainName:       CKeystoneAdminDomainName,
		TenantName:       CKeystoneAdminTenantName,
	})
	if err != nil {
		return fmt.Errorf("unable to create provider client: %w", err)
	}

	identityClient, err := openstack.NewIdentityV3(providerClient, gophercloud.EndpointOpts{})
	if err != nil {
		return fmt.Errorf("unable to create identity client: %w", err)
	}

	cephUser, err := users.Create(ctx, identityClient, users.CreateOpts{
		Name:     CKeystoneCephUsername,
		Password: CKeystoneCephPassword,
		DomainID: keystoneEnv.DefaultDomain.ID,
	}).Extract()
	if err != nil {
		return fmt.Errorf("unable to create user: %w", err)
	}

	var adminRole *roles.Role
	err = roles.List(identityClient, roles.ListOpts{
		Name: CkeystoneAdminRoleName,
	}).EachPage(ctx, func(ctx context.Context, p pagination.Page) (bool, error) {
		roleList, err := roles.ExtractRoles(p)
		if err != nil {
			return false, fmt.Errorf("unable to extract roles: %w", err)
		}
		for _, role := range roleList {
			if role.Name == CkeystoneAdminRoleName {
				adminRole = &role
				return false, nil
			}
		}
		return true, nil
	})
	if err != nil {
		return fmt.Errorf("unable to list roles: %w", err)
	}
	if adminRole == nil {
		return errors.New("unable to find admin role")
	}

	if err := roles.Assign(ctx, identityClient, adminRole.ID, roles.AssignOpts{
		UserID:    cephUser.ID,
		ProjectID: keystoneEnv.ServiceProject.ID,
	}).ExtractErr(); err != nil {
		return fmt.Errorf("unable to add user to admin role: %w", err)
	}

	operatorRole, err := roles.Create(ctx, identityClient, roles.CreateOpts{
		Name: CKeystoneCephOperatorRole,
	}).Extract()
	if err != nil {
		return fmt.Errorf("unable to create ceph operator role: %w", err)
	}

	resellerRole, err := roles.Create(ctx, identityClient, roles.CreateOpts{
		Name: CKeystoneCephResellerRole,
	}).Extract()
	if err != nil {
		return fmt.Errorf("unable to create ceph reseller role: %w", err)
	}

	cephRGWConfig := CephRGWTemplateValues{
		WithKeystone:     true,
		AuthHost:         keystoneEnv.Host.NAT,
		ExternalAuthPort: keystoneEnv.ExternalPort.Exposed,
		AdminProject:     keystoneEnv.ServiceProject.Name,
		AdminDomain:      keystoneEnv.DefaultDomain.Name,
		AdminUser:        cephUser.Name,
		AdminPassword:    CKeystoneCephPassword,
		OperatorRole:     operatorRole.Name,
		ResellerRole:     resellerRole.Name,
	}

	cephKeystoneTemplate, err := template.New("ceph-keystone.conf").Parse(cephKeystoneConf)
	if err != nil {
		return fmt.Errorf("unable to create ceph keystone config template: %w", err)
	}

	templateBuffer := &bytes.Buffer{}

	if err := cephKeystoneTemplate.Execute(templateBuffer, &cephRGWConfig); err != nil {
		return fmt.Errorf("unable to create keystone config out of template: %w", err)
	}

	apiNATPort := fmt.Sprintf(CNATPortTemplate, CCephAPIPort)

	req := testcontainers.ContainerRequest{
		Image:      CCephImage,
		WaitingFor: wait.ForHTTP("/").WithStartupTimeout(5 * time.Minute).WithPort(apiNATPort),
		Env: map[string]string{
			"CEPH_DEMO_UID":   CCephDemoUID,
			"CEPH_EXTRA_CONF": templateBuffer.String(),
		},
		HostAccessPorts: []int{CCephAPIPort},
		ExposedPorts:    []string{apiNATPort},
		Networks:        []string{env.network.Name},
		LogConsumerCfg: &testcontainers.LogConsumerConfig{
			Opts:      []testcontainers.LogProductionOption{testcontainers.WithLogProductionTimeout(1 * time.Second)},
			Consumers: []testcontainers.LogConsumer{NewContainerLogConsumer(componentName, componentConfig.DisabledLogs)},
		},
	}

	container, err := env.startContainer(ctx, componentName, req)
	if err != nil {
		return fmt.Errorf("unable to start ceph container: %w", err)
	}

	if err := createCephSystemUser(ctx, container); err != nil {
		return err
	}

	containerIP, err := container.ContainerIP(ctx)
	if err != nil {
		return fmt.Errorf("unable to get ceph container ip: %w", err)
	}

	containerHost, err := container.Host(ctx)
	if err != nil {
		return fmt.Errorf("unable to get ceph container host: %w", err)
	}

	apiForwardedPort, err := container.MappedPort(ctx, apiNATPort)
	if err != nil {
		return fmt.Errorf("unable to get ceph api forwarded port: %w", err)
	}

	cephService, err := services.Create(ctx, identityClient, services.CreateOpts{
		Type: CKeystoneObjectStoreServiceType,
		Name: CKeystoneCephServiceName,
	}).Extract()
	if err != nil {
		return fmt.Errorf("unable to create ceph service: %w", err)
	}

	_, err = endpoints.Create(ctx, identityClient, endpoints.CreateOpts{
		Name:         CKeystoneCephEndpointName,
		Availability: gophercloud.AvailabilityInternal,
		URL:          fmt.Sprintf(CKeystoneCephEndpointURLTemplate, containerHost, apiForwardedPort.Num()),
		ServiceID:    cephService.ID,
	}).Extract()
	if err != nil {
		return fmt.Errorf("unable to create internal ceph endpoint: %w", err)
	}

	_, err = endpoints.Create(ctx, identityClient, endpoints.CreateOpts{
		Name:         CKeystoneCephEndpointName,
		Availability: gophercloud.AvailabilityPublic,
		URL:          fmt.Sprintf(CKeystoneCephEndpointURLTemplate, containerHost, apiForwardedPort.Num()),
		ServiceID:    cephService.ID,
	}).Extract()
	if err != nil {
		return fmt.Errorf("unable to create public ceph endpoint: %w", err)
	}

	env.accessConfigs[componentName] = CephAccessConfig{
		Port: ContainerPort{
			Exposed:   CCephAPIPort,
			Forwarded: int(apiForwardedPort.Num()),
		},
		Host: ContainerHost{
			NAT:   containerIP,
			Local: containerHost,
		},
		Keystone: StorageKeystoneAccessConfig{
			EndpointName: CKeystoneCephEndpointName,
			ServiceType:  CKeystoneObjectStoreServiceType,
			OperatorRole: operatorRole,
			ResellerRole: resellerRole,
		},
		SystemUser:     CCephSystemUserAccessToken,
		SystemPassword: CCephSystemUserSecretToken,
	}

	return nil
}

const cRGWVaultTokenPath = "/etc/rgw-vault-token"

// prepareRGWVault creates the key in Vault and returns the RGW configuration that uses them.
func prepareRGWVault(ctx context.Context, env *TestEnvironment, vault *rgwVault) (conf string, token testcontainers.ContainerFile, err error) {
	access, err := env.GetVaultAccessConfig(vault.instanceName)
	if err != nil {
		return "", token, err
	}
	client, err := access.Client(access.RootToken)
	if err != nil {
		return "", token, err
	}

	const mount = "rgw-kms"
	if err := client.Sys().MountWithContext(ctx, mount, &vaultapi.MountInput{Type: "transit"}); err != nil {
		return "", token, fmt.Errorf("unable to mount the Vault transit engine: %w", err)
	}
	if _, err := client.Logical().WriteWithContext(ctx, mount+"/keys/"+vault.keyID, nil); err != nil {
		return "", token, fmt.Errorf("unable to create the Vault key %q: %w", vault.keyID, err)
	}

	conf = strings.Join([]string{
		// the containers use plain HTTP, for which RGW rejects encryption by default
		"rgw crypt require ssl = false",
		"rgw crypt s3 kms backend = vault",
		"rgw crypt vault auth = token",
		"rgw crypt vault token file = " + cRGWVaultTokenPath,
		"rgw crypt vault addr = https://" + net.JoinHostPort(access.Host.NAT, strconv.Itoa(access.Port.Exposed)),
		"rgw crypt vault verify ssl = false",
		"rgw crypt vault secret engine = transit",
		"rgw crypt vault prefix = /v1/" + mount,
	}, "\n")
	return conf, testcontainers.ContainerFile{
		Reader:            strings.NewReader(access.RootToken),
		ContainerFilePath: cRGWVaultTokenPath,
		FileMode:          CVaultFileMode,
	}, nil
}

func startStandaloneCephInstance(ctx context.Context, env *TestEnvironment, componentName string, componentConfig *ComponentCreationConfig) error {
	apiNATPort := fmt.Sprintf(CNATPortTemplate, CCephAPIPort)

	req := testcontainers.ContainerRequest{
		Image:      CCephImage,
		WaitingFor: wait.ForHTTP("/").WithStartupTimeout(5 * time.Minute).WithPort(apiNATPort),
		Env: map[string]string{
			"CEPH_DEMO_UID":   CCephDemoUID,
			"CEPH_EXTRA_CONF": "[client.rgw.demo]\nrgw dns name = localhost",
		},
		HostAccessPorts: append([]int{CCephAPIPort}, componentConfig.HostAccessPorts...),
		ExposedPorts:    []string{apiNATPort},
		Networks:        []string{env.network.Name},
		LogConsumerCfg: &testcontainers.LogConsumerConfig{
			Opts:      []testcontainers.LogProductionOption{testcontainers.WithLogProductionTimeout(1 * time.Second)},
			Consumers: []testcontainers.LogConsumer{NewContainerLogConsumer(componentName, componentConfig.DisabledLogs)},
		},
	}

	if componentConfig.RGWVault != nil {
		conf, token, err := prepareRGWVault(ctx, env, componentConfig.RGWVault)
		if err != nil {
			return err
		}
		req.Env["CEPH_EXTRA_CONF"] += "\n" + conf
		req.Files = append(req.Files, token)
		req.LifecycleHooks = append(req.LifecycleHooks, testcontainers.ContainerLifecycleHooks{
			// RGW runs as ceph and accepts only a token file with mode 0600
			PostStarts: []testcontainers.ContainerHook{func(ctx context.Context, instance testcontainers.Container) error {
				code, _, err := instance.Exec(ctx, []string{"chown", "ceph:", cRGWVaultTokenPath})
				if err == nil && code != 0 {
					err = fmt.Errorf("chown exited with code %d", code)
				}
				if err != nil {
					return fmt.Errorf("unable to give RGW access to its Vault token: %w", err)
				}
				return nil
			}},
		})
	}

	container, err := env.startContainer(ctx, componentName, req)
	if err != nil {
		return fmt.Errorf("unable to start ceph container: %w", err)
	}

	if err := createCephSystemUser(ctx, container); err != nil {
		return err
	}

	containerIP, err := container.ContainerIP(ctx)
	if err != nil {
		return fmt.Errorf("unable to get ceph container ip: %w", err)
	}

	containerHost, err := container.Host(ctx)
	if err != nil {
		return fmt.Errorf("unable to get ceph container host: %w", err)
	}

	apiForwardedPort, err := container.MappedPort(ctx, apiNATPort)
	if err != nil {
		return fmt.Errorf("unable to get ceph api forwarded port: %w", err)
	}

	env.accessConfigs[componentName] = CephAccessConfig{
		Port: ContainerPort{
			Exposed:   CCephAPIPort,
			Forwarded: int(apiForwardedPort.Num()),
		},
		Host: ContainerHost{
			NAT:   containerIP,
			Local: containerHost,
		},
		SystemUser:     CCephSystemUserAccessToken,
		SystemPassword: CCephSystemUserSecretToken,
	}

	return nil
}

func (r *TestEnvironment) startContainer(ctx context.Context, name string, req testcontainers.ContainerRequest) (testcontainers.Container, error) {
	instance, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})

	// A readiness check can fail after Docker creates the container. Register it
	// before checking the error so startup and normal teardown share one owner.
	if instance != nil {
		r.terminators[name] = func(ctx context.Context) error {
			return stopContainer(ctx, instance)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("unable to create container: %w", err)
	}

	return instance, nil
}

func stopContainer(ctx context.Context, instance testcontainers.Container) error {
	// Let testcontainers own removal. The same deadline covers both stopping
	// the service and removing the container and its volumes.
	err := instance.Terminate(ctx, testcontainers.StopTimeout(CContainerStopDeadline))
	if err != nil && !onlyContainerNotFound(err) {
		return fmt.Errorf("unable to terminate container: %w", err)
	}

	return nil
}

type joinedErrors interface {
	error
	Unwrap() []error
}

// Terminate can join a failed stop hook with a successful prior removal.
// Only an already absent container makes every part of cleanup safe to skip.
func onlyContainerNotFound(err error) bool {
	group, ok := errors.AsType[joinedErrors](err)
	if !ok {
		return errdefs.IsNotFound(err)
	}

	for _, cause := range group.Unwrap() {
		if !onlyContainerNotFound(cause) {
			return false
		}
	}

	return true
}
