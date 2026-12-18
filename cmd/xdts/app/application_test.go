package app

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	appconfig "xdts.io/mysql/cmd/xdts/app/config"
	"xdts.io/mysql/internal/config"
)

func TestServicesLoadExplicitConfigurationPath(t *testing.T) {
	t.Chdir(t.TempDir())
	manager := `apiVersion: core.mysql.xdts.io/v1alpha1
kind: ManagerConfiguration
spec:
  log:
    level: warn
  manager:
    listen: ':8090'
    schemaDSN: manager:secret@tcp(127.0.0.1:3306)/xdts
    adminUsername: admin
    adminPassword: sample-password
    credentialKeyFile: keys/manager.key
`
	node := `apiVersion: core.mysql.xdts.io/v1alpha1
kind: NodeConfiguration
spec:
  log:
    level: warn
  p2p:
    managers: tls://127.0.0.1:8081
  node:
    id: yaml-device
    enrollmentToken: sample-enrollment-token
    sqlMaxOpen: 16
    transactionWriteBurst: true
    storage:
      keyFile: keys/node.key
`
	for name, document := range map[string]string{"manager-custom.yaml": manager, "node-custom.yaml": node} {
		if err := os.WriteFile(name, []byte(document), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for name, value := range map[string]string{
		"DTS_LOG_LEVEL":                    "debug",
		"DTS_P2P_RETRY_LIMIT":              "invalid",
		"DTS_MANAGER_LISTEN":               ":8099",
		"DTS_MANAGER_SCHEMA_DSN":           "invalid",
		"DTS_MANAGER_ADMIN_PASSWORD":       "invalid",
		"DTS_CREDENTIAL_KEY_FILE":          "keys/other-manager.key",
		"DTS_NODE_ID":                      "env-device",
		"DTS_NODE_KEY_FILE":                "keys/other-node.key",
		"DTS_NODE_SQL_MAX_OPEN":            "99",
		"DTS_NODE_TRANSACTION_WRITE_BURST": "false",
	} {
		t.Setenv(name, value)
	}

	for role, name := range map[string]string{"manager": "manager-custom.yaml", "node": "node-custom.yaml", "relay": "node-custom.yaml"} {
		t.Run(role, func(t *testing.T) {
			var result *config.Config
			run := func(_ context.Context, completed appconfig.CompletedConfig) error {
				var err error
				result, err = completed.BootstrapConfig()
				return err
			}
			application := New()
			switch role {
			case "manager":
				application.runManager = run
			case "node":
				application.runNode = run
			case "relay":
				application.runRelay = run
			}
			path, err := filepath.Abs(name)
			if err != nil {
				t.Fatal(err)
			}
			command := application.NewCommand()
			command.SetArgs([]string{role, "--config", name})
			if err := command.ExecuteContext(t.Context()); err != nil {
				t.Fatal(err)
			}
			if result == nil || result.FilePath != path || result.Log.GetLevel() != "warn" {
				t.Fatalf("expected %s with log level warn", path)
			}
			if role == "manager" {
				if result.Manager.GetListen() != ":8090" || result.Manager.GetCredentialKeyFile() != "keys/manager.key" {
					t.Fatal("manager listener and credential key path must come from YAML")
				}
				return
			}
			if result.Node.GetId() != "yaml-device" || result.Node.GetSqlMaxOpen() != 16 || !result.Node.GetTransactionWriteBurst() || result.Node.GetStorage().GetKeyFile() != "keys/node.key" {
				t.Fatal("device identity, SQL settings and credential key path must come from YAML")
			}
		})
	}
}

func TestServiceCommandsRequireRoleYAML(t *testing.T) {
	t.Chdir(t.TempDir())
	application := New()
	for role, name := range map[string]string{"manager": "manager.yaml", "node": "node.yaml", "relay": "node.yaml"} {
		command := application.NewCommand()
		command.SetArgs([]string{role})
		err := command.ExecuteContext(t.Context())
		if !errors.Is(err, os.ErrNotExist) || !strings.Contains(err.Error(), name) || application.commandExitCode(err) != 1 {
			t.Fatalf("%s startup without %s returned %v", role, name, err)
		}
	}
}

func TestServiceCommandsRejectRuntimeConfigurationFlags(t *testing.T) {
	application := &Application{
		loadConfig: func(string) (*config.Config, error) {
			t.Fatal("configuration loaded despite invalid arguments")
			return nil, nil
		},
	}
	for _, role := range []string{"manager", "node", "relay"} {
		for _, flag := range []string{"--log-level=debug"} {
			var stderr bytes.Buffer
			code := application.Execute(t.Context(), []string{role, flag}, io.Discard, &stderr)
			if code != 2 || !strings.Contains(stderr.String(), "unknown flag: "+strings.SplitN(flag, "=", 2)[0]) {
				t.Fatalf("%s %s exited %d with %q", role, flag, code, stderr.String())
			}
		}
	}
}
