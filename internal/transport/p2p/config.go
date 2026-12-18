// Package p2p delivers authenticated messages over mutually verified TLS between durable peers.
package p2p

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"net"
	"net/url"
	"os"
	"strconv"
	"time"

	"xdts.io/mysql/internal/mesh"
)

const (
	leaseTTL       = 30 * time.Second
	renewInterval  = 5 * time.Second
	maxControlSize = 256 << 10
	// Keep retired Manager identities briefly after their leases lapse.
	managerRetention = time.Hour
)

// DefaultDeviceListen is the shared listener address for a node or relay.
const DefaultDeviceListen = ":2088"

// Config supplies one peer's listener, discovery endpoints and private storage.
// ID and Token are required for a Node. Managers use shared database authority.
// Local identity paths are derived from the deployment directory.
type Config struct {
	relayOnly                 bool
	ID, Token                 string
	Listen, Advertise         string
	Managers                  []string
	RelayPolicy               string
	Relays                    []string
	StoragePath               string
	StorageKeyFile            string
	PublishTimeout            time.Duration
	RetryLimit                int
	CAFile, CertFile, KeyFile string
	// EnrollmentToken is consumed when a device first requests its certificate.
	EnrollmentToken string
}

// Validate checks settings without connecting to another peer.
func (c Config) Validate(manager bool) error { return c.validate(manager, false) }

// ValidateBeforeBootstrap accepts an enrollment token or a locally stored node message key.
func (c Config) ValidateBeforeBootstrap(manager bool) error { return c.validate(manager, true) }

func (c Config) validate(manager, bootstrapping bool) error {
	if _, port, err := net.SplitHostPort(c.Listen); err != nil || port == "" {
		return errors.New("P2P listen must contain a host and port")
	}
	if !validEndpoint(c.Advertise) {
		return errors.New("P2P advertise must be a tls endpoint with an explicit port")
	}
	if c.PublishTimeout < time.Second || c.PublishTimeout > 5*time.Minute || c.RetryLimit < 0 || c.RetryLimit > 20 {
		return errors.New("invalid P2P timeout or retry limit")
	}
	if c.CAFile == "" || c.CertFile == "" || c.KeyFile == "" {
		return errors.New("P2P identity directory is incomplete")
	}
	if manager {
		return nil
	}
	if c.StoragePath == "" {
		return errors.New("P2P private storage path is required")
	}
	if c.ID == "" || len(c.Managers) == 0 {
		return errors.New("P2P node identity and manager endpoints are required")
	}
	if bootstrapping {
		if c.EnrollmentToken == "" && !fileExists(NodeTokenFile(c.KeyFile)) {
			return errors.New("P2P node requires an enrollment token or a stored message key")
		}
	} else if len(c.Token) < 16 {
		return errors.New("missing or invalid node message key")
	}
	for _, endpoint := range c.Managers {
		if !validEndpoint(endpoint) {
			return errors.New("invalid P2P manager endpoint")
		}
	}
	return mesh.ValidateRelayPolicy(c.ID, c.RelayPolicy, c.Relays)
}

// ValidateTLS checks the local trust chain, key pair and advertised DNS/IP
// identity without opening peer storage, listeners or outbound connections.
func (c Config) ValidateTLS() error {
	_, err := c.loadTLS()
	return err
}

// loadTLS returns an immutable configuration for both peer roles. Only the
// explicit cluster CA is trusted; public system roots cannot admit new peers.
func (c Config) loadTLS() (*tls.Config, error) {
	material, err := c.loadMaterial()
	if err != nil {
		return nil, err
	}
	return material.config, nil
}

// loadMaterial reads and checks the files of the TLS configuration of a peer, and returns what it
// loaded of them, see loadTLS.
func (c Config) loadMaterial() (*tlsMaterial, error) {
	if c.CAFile == "" || c.CertFile == "" || c.KeyFile == "" {
		return nil, errors.New("P2P identity directory is incomplete")
	}
	ca, err := os.ReadFile(c.CAFile)
	if err != nil {
		return nil, errors.New("read P2P CA failed")
	}
	certPEM, certErr := os.ReadFile(c.CertFile)
	keyPEM, keyErr := os.ReadFile(c.KeyFile)
	if certErr != nil || keyErr != nil {
		return nil, errors.New("load P2P peer certificate and key failed")
	}
	// What is digested is what is parsed, so that a change of a file after it was read is not taken
	// for what was loaded.
	files := tlsFileStamps{sha256.Sum256(ca), sha256.Sum256(certPEM), sha256.Sum256(keyPEM)}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, errors.New("invalid P2P CA certificate")
	}
	certificate, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, errors.New("load P2P peer certificate and key failed")
	}
	leaf, err := x509.ParseCertificate(certificate.Certificate[0])
	if err != nil {
		return nil, errors.New("invalid P2P peer certificate")
	}
	if leaf.PublicKeyAlgorithm != x509.Ed25519 {
		return nil, errors.New("device identity requires Ed25519, enroll this device again")
	}
	certificate.Leaf = leaf
	intermediates := x509.NewCertPool()
	for _, der := range certificate.Certificate[1:] {
		intermediate, err := x509.ParseCertificate(der)
		if err != nil {
			return nil, errors.New("invalid P2P certificate chain")
		}
		intermediates.AddCert(intermediate)
	}
	options := x509.VerifyOptions{Roots: roots, Intermediates: intermediates, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	if c.Advertise != "" {
		if !validEndpoint(c.Advertise) {
			return nil, errors.New("invalid P2P TLS advertise endpoint")
		}
		endpoint, _ := url.Parse(c.Advertise)
		options.DNSName = endpoint.Hostname()
	}
	if _, err := leaf.Verify(options); err != nil {
		return nil, errors.New("P2P peer certificate must be valid for server authentication and advertise host")
	}
	options.DNSName = ""
	options.KeyUsages = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	if _, err := leaf.Verify(options); err != nil {
		return nil, errors.New("P2P peer certificate must be valid for client authentication")
	}
	return &tlsMaterial{
		config: &tls.Config{
			MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{certificate},
			RootCAs: roots, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert,
			// Each connection is made on its own and none is resumed: a ticket would carry the client
			// certificate of one connection into the next, and this peer has no use for it.
			SessionTicketsDisabled: true,
		},
		authorities: parseAuthorities(ca),
		files:       files,
		source:      c,
	}, nil
}

// DeviceEndpoint gives an addressless device a stable TLS name. The mesh
// dials discovered addresses and never tries to resolve this reserved name.
func DeviceEndpoint(id, listen string) (string, error) {
	_, port, err := net.SplitHostPort(listen)
	if err != nil {
		return "", errors.New("invalid device listening address")
	}
	sum := sha256.Sum256([]byte(id))
	return "tls://" + net.JoinHostPort(hex.EncodeToString(sum[:16])+".xdts.invalid", port), nil
}

// validTLSLifetime checks reused connections too: TLS handshakes validate time
// once, while busy RPC streams may outlive their certificate's validity period.
func validTLSLifetime(state tls.ConnectionState, local *x509.Certificate) bool {
	now := time.Now()
	valid := func(certificate *x509.Certificate) bool {
		return certificate != nil && !now.Before(certificate.NotBefore) && !now.After(certificate.NotAfter)
	}
	if !valid(local) {
		return false
	}
	for _, chain := range state.VerifiedChains {
		trusted := true
		for _, certificate := range chain {
			trusted = trusted && valid(certificate)
		}
		if trusted {
			return true
		}
	}
	return false
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func validEndpoint(endpoint string) bool {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "tls" || u.Hostname() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Port() == "" {
		return false
	}
	if port := u.Port(); port != "" {
		number, err := strconv.Atoi(port)
		return err == nil && number > 0 && number <= 65535
	}
	return true
}
