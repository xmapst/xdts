// Package config loads and validates versioned process bootstrap documents.
package config

import (
	"errors"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/go-viper/mapstructure/v2"
	jsonparser "github.com/knadh/koanf/parsers/json"
	tomlparser "github.com/knadh/koanf/parsers/toml"
	"github.com/knadh/koanf/parsers/yaml"
	"github.com/knadh/koanf/providers/confmap"
	"github.com/knadh/koanf/v2"
	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/transport/p2p"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
)

// Reject implausibly short durations caused by missing or incorrect units.
const (
	minHistoryRetention  = 24 * time.Hour
	minSessionTTL        = time.Minute
	minHeartbeatTimeout  = time.Second
	minHeartbeatInterval = 100 * time.Millisecond
)

// Config contains decoded bootstrap settings and their resource type.
type Config struct {
	IdentityDir string                         `json:"-"`
	FilePath    string                         `json:"-"`
	KindMeta    *metav1.KindMeta               `json:"-"`
	P2P         *corev1alpha1.P2PConfiguration `json:"p2p"`
	Log         *corev1alpha1.LogConfiguration `json:"log"`
	Manager     *corev1alpha1.ManagerBootstrap `json:"manager"`
	Node        *corev1alpha1.NodeBootstrap    `json:"node"`
}

// Clone copies all settings and preserves absent sections.
func (c *Config) Clone() *Config {
	if c == nil {
		return nil
	}
	return &Config{IdentityDir: c.IdentityDir, FilePath: c.FilePath, KindMeta: cloneSection(c.KindMeta), P2P: cloneSection(c.P2P), Log: cloneSection(c.Log), Manager: cloneSection(c.Manager), Node: cloneSection(c.Node)}
}

// Validate checks shared bootstrap settings without accessing remote services.
func (c *Config) Validate() error {
	if c.KindMeta == nil || c.KindMeta.GetApiVersion() != corev1alpha1.APIVersion || c.KindMeta.GetKind() != corev1alpha1.KindManagerConfiguration && c.KindMeta.GetKind() != corev1alpha1.KindNodeConfiguration {
		return errors.New("unsupported bootstrap resource type")
	}
	if err := ValidateLogConfiguration(c.Log); err != nil {
		return err
	}
	manager := c.KindMeta.GetKind() == corev1alpha1.KindManagerConfiguration
	if err := c.TransportConfig().ValidateBeforeBootstrap(manager); err != nil {
		return fmt.Errorf("spec.p2p: %w", err)
	}
	if !manager {
		return c.validateNodeSettings()
	}
	return c.validateManagerSettings()
}

func (c *Config) validateManagerSettings() error {
	if _, port, err := net.SplitHostPort(c.Manager.GetListen()); err != nil || port == "" {
		return errors.New("spec.manager.listen must contain a host and port")
	}
	if sessionTTL, err := time.ParseDuration(c.Manager.GetSessionTTL()); err != nil || sessionTTL < minSessionTTL {
		return errors.New("spec.manager.sessionTTL must be a duration of at least 1m")
	}
	if heartbeatTimeout, err := time.ParseDuration(c.Manager.GetHeartbeatTimeout()); err != nil || heartbeatTimeout < minHeartbeatTimeout {
		return errors.New("spec.manager.heartbeatTimeout must be a duration of at least 1s")
	}
	if retention := c.Manager.GetHistoryRetention(); retention != "" {
		if duration, err := time.ParseDuration(retention); err != nil || duration < minHistoryRetention {
			return errors.New("spec.manager.historyRetention must be a duration of at least 24h")
		}
	}
	return nil
}

func (c *Config) validateNodeSettings() error {
	if err := database.ValidateBudgetLimit(c.Node.GetSqlMaxOpen()); err != nil {
		return err
	}
	if heartbeatInterval, err := time.ParseDuration(c.Node.GetHeartbeatInterval()); err != nil || heartbeatInterval < minHeartbeatInterval {
		return errors.New("spec.node.heartbeatInterval must be a duration of at least 100ms")
	}
	if c.Node.GetId() != "" && !metav1.ValidID(c.Node.GetId()) {
		return errors.New("spec.node.id must be 1 to 80 letters, digits, hyphens or underscores")
	}
	if c.Node.GetStorage() == nil || strings.TrimSpace(c.Node.GetStorage().GetPath()) == "" {
		return errors.New("spec.node.storage.path is required")
	}
	if dsn := c.Node.GetStorage().GetMysqlDSN(); dsn != "" {
		database, err := mysql.ParseDSN(dsn)
		if err != nil || strings.TrimSpace(database.DBName) == "" || strings.TrimSpace(database.User) == "" {
			return errors.New("spec.node.storage.mysqlDSN must identify a dedicated MySQL database and username")
		}
		if c.Node.GetStorage().GetKeyFile() == "" {
			return errors.New("spec.node.storage.keyFile is required for shared MySQL storage")
		}
	}
	return nil
}

// ValidateManager checks shared settings and manager bootstrap credentials.
func (c *Config) ValidateManager() error {
	if c.KindMeta.GetKind() != corev1alpha1.KindManagerConfiguration {
		return errors.New("manager requires a ManagerConfiguration resource")
	}
	if err := c.Validate(); err != nil {
		return err
	}
	if name := c.Manager.GetAdminUsername(); name == "" || len(name) > 128 || strings.TrimSpace(name) != name {
		return errors.New("spec.manager.adminUsername must contain 1 to 128 bytes without leading or trailing whitespace")
	}
	if len(c.Manager.GetAdminPassword()) < 8 {
		return errors.New("spec.manager.adminPassword must contain at least 8 bytes")
	}
	database, err := mysql.ParseDSN(c.Manager.GetSchemaDSN())
	if err != nil || strings.TrimSpace(database.DBName) == "" || strings.TrimSpace(database.User) == "" {
		return errors.New("spec.manager.schemaDSN must identify a dedicated MySQL database and username")
	}
	if err := ValidatePprofListen(c.Manager.GetPprofListen()); err != nil {
		return fmt.Errorf("spec.manager.pprofListen: %w", err)
	}
	if (c.Manager.GetTlsCertFile() == "") != (c.Manager.GetTlsKeyFile() == "") {
		return errors.New("spec.manager.tlsCertFile and spec.manager.tlsKeyFile must be set together")
	}
	return nil
}

// ValidateNode checks the bootstrap settings and node identity.
func (c *Config) ValidateNode() error {
	if c.KindMeta.GetKind() != corev1alpha1.KindNodeConfiguration {
		return errors.New("node requires a NodeConfiguration resource")
	}
	if err := c.Validate(); err != nil {
		return err
	}
	if !metav1.ValidID(c.Node.GetId()) {
		return errors.New("spec.node.id must be valid")
	}
	return nil
}

// SigningKeyPath is private to the Manager. Its path is never distributed.
func (c *Config) SigningKeyPath() string { return filepath.Join(c.IdentityDir, "ca.key") }

// TransportConfig returns independently owned direct-peer settings.
func (c *Config) TransportConfig() p2p.Config {
	role := "node"
	if c.KindMeta.GetKind() == corev1alpha1.KindManagerConfiguration {
		role = "manager"
	}
	cfg := p2p.Config{
		Listen:         c.P2P.GetListen(),
		Advertise:      c.P2P.GetAdvertise(),
		PublishTimeout: c.P2P.PublishTimeoutDuration(),
		RetryLimit:     int(c.P2P.GetRetryLimit()),
		CAFile:         filepath.Join(c.IdentityDir, "ca.crt"),
		CertFile:       filepath.Join(c.IdentityDir, role+".crt"),
		KeyFile:        filepath.Join(c.IdentityDir, role+".key"),
	}
	if role == "manager" {
		return cfg
	}
	cfg.ID, cfg.Token = c.Node.GetId(), c.Node.GetMessageKey()
	cfg.StoragePath = c.Node.GetStorage().GetPath() + ".p2p.db"
	cfg.StorageKeyFile = c.Node.GetStorage().GetKeyFile()
	cfg.RelayPolicy = c.P2P.GetRelayPolicy()
	cfg.Relays = slices.Clone(c.P2P.GetRelays())
	cfg.EnrollmentToken = c.Node.GetEnrollmentToken()
	for endpoint := range strings.SplitSeq(c.P2P.GetManagers(), ",") {
		if endpoint = strings.TrimSpace(endpoint); endpoint != "" {
			cfg.Managers = append(cfg.Managers, endpoint)
		}
	}
	return cfg
}

func (c *Config) defaults() map[string]any {
	values := c.logDefaults()
	values["p2p.publishTimeout"] = "10s"
	values["p2p.retryLimit"] = int64(3)
	if c.KindMeta.GetKind() == corev1alpha1.KindManagerConfiguration {
		maps.Copy(values, map[string]any{
			"p2p.listen":                "127.0.0.1:8081",
			"p2p.advertise":             "tls://127.0.0.1:8081",
			"manager.listen":            ":8080",
			"manager.sessionTTL":        "8h",
			"manager.heartbeatTimeout":  "30s",
			"manager.historyRetention":  "",
			"manager.pprofListen":       "",
			"manager.tlsCertFile":       "",
			"manager.tlsKeyFile":        "",
			"manager.credentialKeyFile": "",
			"manager.schemaDSN":         "",
			"manager.adminUsername":     "",
			"manager.adminPassword":     "",
		})
	} else {
		maps.Copy(values, map[string]any{
			"p2p.listen":                 p2p.DefaultDeviceListen,
			"p2p.advertise":              "",
			"p2p.managers":               "",
			"p2p.relayPolicy":            "",
			"p2p.relays":                 []string{},
			"node.id":                    "",
			"node.name":                  "",
			"node.enrollmentToken":       "",
			"node.heartbeatInterval":     "5s",
			"node.storage.path":          "data/runtime.db",
			"node.storage.mysqlDSN":      "",
			"node.storage.keyFile":       "",
			"node.sqlMaxOpen":            int64(0),
			"node.transactionWriteBurst": false,
		})
	}
	return values
}

func cloneSection[T proto.Message](section T) T {
	if !section.ProtoReflect().IsValid() {
		return section
	}
	return proto.Clone(section).(T)
}

// Load reads a JSON, YAML or TOML bootstrap document, applies defaults and validates its fields.
func Load(path string) (*Config, error) {
	var cfg = new(Config)
	if strings.TrimSpace(path) == "" {
		return cfg, errors.New("configuration file path is required")
	}
	var parser koanf.Parser
	switch strings.ToLower(filepath.Ext(path)) {
	case ".json":
		parser = jsonparser.Parser()
	case ".toml":
		parser = tomlparser.Parser()
	case ".yaml", ".yml":
		parser = yaml.Parser()
	default:
		return cfg, errors.New("configuration file extension must be .json, .yaml, .yml or .toml")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return cfg, fmt.Errorf("read bootstrap configuration failed: %w", err)
	}
	document, err := parser.Unmarshal(data)
	if err != nil {
		return cfg, errors.New("parse bootstrap configuration failed")
	}
	fields, typeMeta, err := cfg.bootstrapFields(document)
	if err != nil {
		return cfg, err
	}
	cfg.KindMeta = typeMeta
	defaults := cfg.defaults()
	k := koanf.New(".")
	if err := k.Load(confmap.Provider(defaults, "."), nil); err != nil {
		return cfg, errors.New("load bootstrap defaults failed")
	}
	if err := k.Load(confmap.Provider(fields, ""), nil); err != nil {
		return cfg, errors.New("load bootstrap configuration failed")
	}
	for _, key := range k.Keys() {
		if _, ok := defaults[key]; !ok {
			return cfg, fmt.Errorf("unknown bootstrap configuration key %q", key)
		}
	}
	if err = k.UnmarshalWithConf("", &cfg, koanf.UnmarshalConf{DecoderConfig: &mapstructure.DecoderConfig{
		TagName: "json", ErrorUnused: true,
		DecodeHook: mapstructure.StringToTimeDurationHookFunc(),
	}}); err != nil {
		return cfg, errors.New("decode bootstrap fields failed")
	}
	cfg.FilePath, err = filepath.Abs(path)
	if err != nil {
		return cfg, err
	}
	cfg.IdentityDir = filepath.Join(filepath.Dir(cfg.FilePath), "pki")
	if typeMeta.GetKind() == corev1alpha1.KindManagerConfiguration {
		cfg.IdentityDir = filepath.Join(filepath.Dir(cfg.FilePath), ".xdts", "manager")
	} else if cfg.P2P.GetAdvertise() == "" {
		cfg.P2P.Advertise, err = p2p.DeviceEndpoint(cfg.Node.GetId(), cfg.P2P.GetListen())
		if err != nil {
			return cfg, err
		}
	}
	if err = cfg.Validate(); err != nil {
		return cfg, err
	}
	return cfg, nil
}

// ValidatePprofListen allows only loopback IP literals for the unauthenticated profiling endpoint.
// An empty address disables the listener.
func ValidatePprofListen(address string) error {
	if address == "" {
		return nil
	}
	target, err := netip.ParseAddrPort(address)
	if err != nil || !target.Addr().IsLoopback() {
		return errors.New("must be a loopback IP address and port, such as 127.0.0.1:6060")
	}
	return nil
}
