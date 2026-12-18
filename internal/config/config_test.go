package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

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
