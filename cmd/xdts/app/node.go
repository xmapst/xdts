package app

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"time"

	"github.com/spf13/cobra"

	appconfig "xdts.io/mysql/cmd/xdts/app/config"
	"xdts.io/mysql/cmd/xdts/app/options"
	"xdts.io/mysql/internal/credential"
	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/node"
	"xdts.io/mysql/internal/store"
	"xdts.io/mysql/internal/transport"
	"xdts.io/mysql/internal/transport/p2p"
)

func (a *Application) newNodeCommand() *cobra.Command {
	opts := options.NewNodeOptions(a.loadConfig)
	command := &cobra.Command{
		Use: "node", Short: "Run the node service", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := opts.Config()
			if err != nil {
				return &serviceError{cause: err, role: "node", bootstrap: true}
			}
			if err := a.runNode(cmd.Context(), cfg.Complete()); err != nil {
				if _, ok := errors.AsType[*serviceError](err); ok {
					return err
				}
				return &serviceError{cause: err, role: "node"}
			}
			return nil
		},
	}
	opts.AddFlags(command.Flags())
	return command
}

type nodeService struct{}

// Run prepares node dependencies and closes them after its owner stops.
func (s *nodeService) Run(ctx context.Context, completed appconfig.CompletedConfig) (result error) {
	cfg, err := completed.BootstrapConfig()
	if err != nil {
		return err
	}
	sqlLimit, err := database.SQLConnectionLimit()
	if err != nil {
		return err
	}
	peer := cfg.TransportConfig()
	bootstrap := func(ctx context.Context) error {
		enrolled, err := peer.Bootstrap(ctx)
		if err != nil {
			return err
		}
		if err := enrolled.ValidateTLS(); err != nil {
			return err
		}
		peer, cfg.Node.MessageKey = enrolled, enrolled.Token
		return nil
	}
	dsn := cfg.Node.GetStorage().GetMysqlDSN()
	if dsn == "" {
		if err := bootstrap(ctx); err != nil {
			return err
		}
	}
	runtime := &serviceRuntime{role: "node"}
	if err := runtime.OpenLogging(cfg.Log); err != nil {
		return err
	}
	defer runtime.Finish(&result)
	if sqlLimit > 0 {
		slog.Info("node datasource SQL budget enabled", "max_open", sqlLimit)
	}
	stopWatch, err := cfg.WatchLevel(runtime.output.setLevel)
	if err != nil {
		return err
	}
	defer stopWatch()
	var storage store.Interface
	var openBus func() (transport.Bus, error)
	var nodeState *store.NodeMySQL
	storagePath := cfg.Node.GetStorage().GetPath()
	if dsn != "" {
		for _, path := range []string{storagePath, peer.StoragePath} {
			if stat, err := os.Stat(path); err == nil && stat.Size() != 0 {
				return errors.New("shared node storage cannot start over existing local node state")
			} else if err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
		if os.Getenv("DTS_NODE_KEY_FILE") == "" {
			return errors.New("shared node storage requires DTS_NODE_KEY_FILE on each replica")
		}
		key, err := credential.Local("DTS_NODE_KEY_FILE", "")
		if err != nil {
			return err
		}
		slog.Info("waiting for shared node storage", slog.String("node_id", cfg.Node.GetId()))
		nodeState, err = store.OpenNodeMySQL(ctx, dsn, cfg.Node.GetId(), key)
		if err != nil {
			return err
		}
		defer nodeState.Close()
		runCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		stop := context.AfterFunc(nodeState.Context(), cancel)
		defer stop()
		ctx = runCtx
		// Only the active replica may enroll or load the current TLS material.
		// A standby can wait while the previous owner renews the certificate.
		if err := bootstrap(ctx); err != nil {
			return err
		}
		storage, err = nodeState.Runtime(ctx)
		if err != nil {
			return err
		}
		openBus = func() (transport.Bus, error) { return p2p.NewSharedNode(peer, nodeState, key) }
	} else {
		storage, err = store.NewSQLite(storagePath)
		openBus = func() (transport.Bus, error) { return runtime.OpenTransport(cfg) }
	}
	if err != nil {
		return err
	}
	defer storage.Close()
	bus, err := openBus()
	if err != nil {
		return err
	}
	defer bus.Close()
	worker, err := node.New(cfg.Node, storage, bus)
	if err != nil {
		return err
	}
	slog.SetDefault(slog.New(runtime.output.Handler(worker.LogWriter(), slog.String("role", "node"), slog.String("node_id", cfg.Node.GetId()))))
	if sqlLimit > 0 {
		monitor, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			ticker := time.NewTicker(30 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-monitor.Done():
					return
				case <-ticker.C:
					s := database.SQLBudgetStats()
					slog.Info("node datasource SQL budget", "used", s.Used, "max_open", s.Limit,
						"used_percent", 100*float64(s.Used)/float64(s.Limit), "waiting", s.Waiting,
						"wait_total", s.Waits, "wait_ms_total", s.WaitNanos/1e6,
						"timeout_total", s.Timeouts, "cancel_total", s.Canceled)
				}
			}
		}()
		defer func() { stop(); <-done }()
	}
	slog.Info("node starting", slog.String("node_id", cfg.Node.GetId()), slog.String("version", version))
	if nodeState != nil {
		return errors.Join(worker.Run(ctx), context.Cause(nodeState.Context()))
	}
	return worker.Run(ctx)
}
