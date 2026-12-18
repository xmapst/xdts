package options

import (
	appconfig "xdts.io/mysql/cmd/xdts/app/config"
	bootstrapconfig "xdts.io/mysql/internal/config"
)

// ManagerOptions loads the manager configuration from a configuration file.
type ManagerOptions struct {
	bootstrapOptions
}

// Config loads and validates settings for the manager role.
func (o *ManagerOptions) Config(path string) (*appconfig.Config, error) {
	cfg, err := o.load(path)
	if err != nil {
		return nil, err
	}
	if err := cfg.ValidateManager(); err != nil {
		return nil, err
	}
	return &appconfig.Config{ComponentConfig: cfg}, nil
}

// NewManagerOptions prepares independent manager options with a replaceable loader.
// A nil loader selects the process bootstrap configuration loader.
func NewManagerOptions(loadConfig func(string) (*bootstrapconfig.Config, error)) *ManagerOptions {
	return &ManagerOptions{bootstrapOptions: bootstrapOptions{loader: loadConfig}}
}
