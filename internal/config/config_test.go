package config

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestLoadNodeRelayPolicy(t *testing.T) {
	const prefix = `apiVersion: core.mysql.xdts.io/v1alpha1
kind: NodeConfiguration
spec:
  node:
    id: test-node
    enrollmentToken: sample-enrollment-token
  p2p:
    managers: tls://127.0.0.1:8081
`
	for _, tc := range []struct {
		name   string
		fields string
		valid  bool
	}{
		{name: "ordered relay IDs", fields: "    relayPolicy: required\n    relays: [relay-b, relay-a]\n", valid: true},
		{name: "unknown policy", fields: "    relayPolicy: fallback\n"},
		{name: "missing list", fields: "    relayPolicy: required\n"},
		{name: "duplicate ID", fields: "    relayPolicy: prefer\n    relays: [relay-a, relay-a]\n"},
		{name: "own ID", fields: "    relayPolicy: prefer\n    relays: [test-node]\n"},
		{name: "external endpoint", fields: "    relayPolicy: prefer\n    relays: ['tls://localhost:2088']\n"},
		{name: "numeric ID", fields: "    relayPolicy: prefer\n    relays: [123]\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "node.yaml")
			if err := os.WriteFile(path, []byte(prefix+tc.fields), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, err := Load(path)
			if !tc.valid {
				if err == nil || !strings.Contains(strings.ToLower(err.Error()), "relay") {
					t.Fatalf("expected relay configuration error, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			transport := cfg.TransportConfig()
			if transport.RelayPolicy != "required" || !slices.Equal(transport.Relays, []string{"relay-b", "relay-a"}) {
				t.Fatalf("policy %q, relay IDs %v", transport.RelayPolicy, transport.Relays)
			}
		})
	}
}

func TestLoadRejectsNonIntegerSQLConnectionLimits(t *testing.T) {
	const document = `apiVersion: core.mysql.xdts.io/v1alpha1
kind: NodeConfiguration
spec:
  p2p:
    managers: tls://127.0.0.1:8081
  node:
    id: test-device
    enrollmentToken: sample-enrollment-token
    sqlMaxOpen: `
	for _, value := range []string{`"16"`, "16.5", "true"} {
		t.Run(value, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "node.yaml")
			if err := os.WriteFile(path, []byte(document+value+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := Load(path); err == nil || !strings.Contains(err.Error(), "spec.node.sqlMaxOpen") {
				t.Fatalf("sqlMaxOpen %s returned %v", value, err)
			}
		})
	}
}

func TestLoadSupportsFileConfigurationFormats(t *testing.T) {
	documents := map[string]string{
		"config.json": `{"apiVersion":"core.mysql.xdts.io/v1alpha1","kind":"ManagerConfiguration","spec":{"manager":{"listen":":8090"}}}`,
		"config.toml": "apiVersion = \"core.mysql.xdts.io/v1alpha1\"\nkind = \"ManagerConfiguration\"\n\n[spec.manager]\nlisten = \":8090\"\n",
		"config.yaml": "apiVersion: core.mysql.xdts.io/v1alpha1\nkind: ManagerConfiguration\nspec:\n  manager:\n    listen: ':8090'\n",
	}
	for name, document := range documents {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), name)
			if err := os.WriteFile(path, []byte(document), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, err := Load(path)
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Manager.GetListen() != ":8090" {
				t.Fatalf("manager listen = %q", cfg.Manager.GetListen())
			}
		})
	}
}

func TestLoadRelayListInOtherFileFormats(t *testing.T) {
	documents := map[string]string{
		"node.json": `{
			"apiVersion":"core.mysql.xdts.io/v1alpha1", "kind":"NodeConfiguration",
			"spec":{"node":{"id":"test-node","enrollmentToken":"sample-enrollment-token"},
			"p2p":{"managers":"tls://127.0.0.1:8081","relayPolicy":"prefer","relays":["relay-b","relay-a"]}}
		}`,
		"node.toml": `apiVersion = "core.mysql.xdts.io/v1alpha1"
kind = "NodeConfiguration"
[spec.node]
id = "test-node"
enrollmentToken = "sample-enrollment-token"
[spec.p2p]
managers = "tls://127.0.0.1:8081"
relayPolicy = "prefer"
relays = ["relay-b", "relay-a"]
`,
	}
	for name, body := range documents {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), name)
			if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, err := Load(path)
			if err != nil {
				t.Fatal(err)
			}
			transport := cfg.TransportConfig()
			if transport.RelayPolicy != "prefer" || !slices.Equal(transport.Relays, []string{"relay-b", "relay-a"}) {
				t.Fatalf("policy %q, relay IDs %v", transport.RelayPolicy, transport.Relays)
			}
		})
	}
}
