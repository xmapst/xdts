package app

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/spf13/cobra"

	appconfig "xdts.io/mysql/cmd/xdts/app/config"
	"xdts.io/mysql/cmd/xdts/app/options"
	"xdts.io/mysql/internal/manager/pki"
	"xdts.io/mysql/resource"
)

func (a *Application) newManagerCommand() *cobra.Command {
	opts := options.NewManagerOptions(a.loadConfig)
	configPath := "manager.yaml"
	command := &cobra.Command{
		Use: "manager", Short: "Run the manager service", Args: cobra.NoArgs,
		Long: "Run the manager service using a bootstrap configuration file.",
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := opts.Config(configPath)
			if err != nil {
				return &serviceError{cause: err, role: "manager", bootstrap: true}
			}
			if err := a.runManager(cmd.Context(), cfg.Complete()); err != nil {
				if _, ok := errors.AsType[*serviceError](err); ok {
					return err
				}
				return &serviceError{cause: err, role: "manager"}
			}
			return nil
		},
	}
	command.Flags().StringVar(&configPath, "config", configPath, "path to the manager configuration file")
	return command
}

// Run serves readiness-gated HTTP while supervising the manager lifecycle.
func (s *managerService) Run(ctx context.Context, completed appconfig.CompletedConfig) (result error) {
	cfg, err := completed.BootstrapConfig()
	if err != nil {
		return err
	}
	if err = pki.EnsureManager(cfg.IdentityDir, cfg.P2P.GetAdvertise()); err != nil {
		return err
	}
	if err := cfg.TransportConfig().ValidateTLS(); err != nil {
		return err
	}
	if _, err := pki.Open(cfg.TransportConfig().CAFile, cfg.SigningKeyPath()); err != nil {
		return err
	}
	assets, err := resource.Assets()
	if err != nil {
		return errors.New("console resources unavailable")
	}
	runtime := &serviceRuntime{role: "manager"}
	if err := runtime.OpenLogging(cfg.Log); err != nil {
		return err
	}
	defer runtime.Finish(&result)
	stopWatch, err := cfg.WatchLevel(runtime.output.setLevel)
	if err != nil {
		return err
	}
	defer stopWatch()
	serviceCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	consoleTLS, err := consoleTLSConfig(cfg.Manager, time.Now())
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", cfg.Manager.GetListen())
	if err != nil {
		return fmt.Errorf("manager HTTP listener failed: %w", err)
	}
	diagnostics, err := openDiagnostics(cfg.Manager.GetPprofListen())
	if err != nil {
		_ = listener.Close()
		return err
	}
	gate := newManagerReadinessHandler(s.retryInterval)
	server := &http.Server{Handler: newConsoleHandler(gate, assets), TLSConfig: consoleTLS, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second}
	if consoleTLS == nil {
		warnPlainConsole(listener.Addr())
	}
	serverResult := make(chan error, 1)
	go func() { serverResult <- serveConsole(server, listener) }()
	if diagnostics != nil {
		go diagnostics.Serve()
		defer diagnostics.Close()
	}
	managerResult := make(chan error, 1)
	go func() { managerResult <- s.supervise(serviceCtx, cfg, gate, runtime.OpenTransport) }()
	slog.Info("manager listening", slog.String("address", listener.Addr().String()), slog.String("version", version))
	managerStopped := false
	select {
	case <-ctx.Done():
	case result = <-managerResult:
		managerStopped = true
	case result = <-serverResult:
	}
	gate.clear(nil)
	cancel()
	shutdownCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	_ = server.Shutdown(shutdownCtx)
	stop()
	if !managerStopped {
		if err := <-managerResult; result == nil {
			result = err
		}
	}
	if errors.Is(result, http.ErrServerClosed) {
		return nil
	}
	return result
}

// newConsoleHandler routes the console port: the readiness-gated API and health
// endpoints, and every other path to the console resources. Runtime profiling is
// not routed here; it has its own opt-in loopback listener, see openDiagnostics.
func newConsoleHandler(gate http.Handler, assets fs.FS) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/api/", gate)
	mux.Handle("/metrics", gate)
	mux.Handle("/apis", gate)
	mux.Handle("/apis/", gate)
	mux.Handle("/healthz", gate)
	mux.Handle("/readyz", gate)
	mux.Handle("/livez", gate)
	mux.Handle("/", newStaticFileHandler(assets))
	return mux
}
