package app

import (
	"context"
	"errors"
	"log/slog"

	"github.com/spf13/cobra"

	appconfig "xdts.io/mysql/cmd/xdts/app/config"
	"xdts.io/mysql/cmd/xdts/app/options"
	"xdts.io/mysql/internal/transport/p2p"
)

func (a *Application) newRelayCommand() *cobra.Command {
	opts := options.NewNodeOptions(a.loadConfig)
	configPath := "node.yaml"
	command := &cobra.Command{
		Use: "relay", Short: "Run a dedicated relay using a device deployment package", Args: cobra.NoArgs,
		Long:    "Run a dedicated relay using a node bootstrap configuration file.",
		Example: "  xdts relay --config node.yaml",
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := opts.Config(configPath)
			if err != nil {
				return &serviceError{cause: err, role: "relay", bootstrap: true}
			}
			if err = a.runRelay(cmd.Context(), cfg.Complete()); err != nil {
				if _, ok := errors.AsType[*serviceError](err); ok {
					return err
				}
				return &serviceError{cause: err, role: "relay"}
			}
			return nil
		},
	}
	command.Flags().StringVar(&configPath, "config", configPath, "path to the node configuration file")
	return command
}

func runRelay(ctx context.Context, completed appconfig.CompletedConfig) (result error) {
	cfg, err := completed.BootstrapConfig()
	if err != nil {
		return err
	}
	runtime := &serviceRuntime{role: "relay"}
	if err = runtime.OpenLogging(cfg.Log); err != nil {
		return err
	}
	defer runtime.Finish(&result)
	stop, err := cfg.WatchLevel(runtime.output.setLevel)
	if err != nil {
		return err
	}
	defer stop()
	transport, err := cfg.TransportConfig().Bootstrap(ctx)
	if err != nil {
		return err
	}
	bus, err := p2p.NewRelay(transport)
	if err != nil {
		return err
	}
	defer bus.Close()
	slog.Info("dedicated relay started", slog.String("device_id", bus.MeshStatus().DeviceID), slog.String("listen", transport.Listen))
	select {
	case <-ctx.Done():
		return nil
	case <-bus.Done():
		return errors.New("relay listener stopped")
	}
}
