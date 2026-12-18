package app

import (
	"context"
	"errors"

	"github.com/spf13/cobra"

	appconfig "xdts.io/mysql/cmd/xdts/app/config"
	"xdts.io/mysql/internal/config"
)

// Application owns command construction and process execution dependencies.
type Application struct {
	loadConfig func(string) (*config.Config, error)
	runManager func(context.Context, appconfig.CompletedConfig) error
	runRelay   func(context.Context, appconfig.CompletedConfig) error
	runNode    func(context.Context, appconfig.CompletedConfig) error
}

type serviceError struct {
	cause     error
	role      string
	bootstrap bool
	reported  bool
}

// Error returns the underlying service failure.
func (e *serviceError) Error() string { return e.cause.Error() }

// Unwrap exposes the cause for error matching.
func (e *serviceError) Unwrap() error { return e.cause }

// NewCommand builds a new command tree for an independent invocation.
func (a *Application) NewCommand() *cobra.Command {
	root := &cobra.Command{
		Use:           "xdts",
		Short:         "Manage and run P2P data synchronization",
		Version:       version,
		Args:          cobra.NoArgs,
		SilenceErrors: true,
		SilenceUsage:  true,
		RunE: func(_ *cobra.Command, _ []string) error {
			return errors.New("a subcommand is required: manager, node, relay or version")
		},
		CompletionOptions: cobra.CompletionOptions{DisableDefaultCmd: true},
	}
	root.SetVersionTemplate("{{.Version}}\n")
	root.AddCommand(a.newManagerCommand(), a.newNodeCommand(), a.newRelayCommand(), a.newVersionCommand())
	return root
}

func (a *Application) commandExitCode(err error) int {
	if err == nil {
		return 0
	}
	if _, ok := errors.AsType[*serviceError](err); ok {
		return 1
	}
	return 2
}

// New creates an application with the production configuration and services.
func New() *Application {
	return &Application{
		loadConfig: config.Load,
		runManager: (&managerService{}).Run,
		runNode:    (&nodeService{}).Run,
		runRelay:   runRelay,
	}
}
