package options

import (
	appconfig "xdts.io/mysql/cmd/xdts/app/config"
	bootstrapconfig "xdts.io/mysql/internal/config"
)

// NodeOptions loads the device configuration from a configuration file.
type NodeOptions struct {
	bootstrapOptions
}

// Config loads and validates settings for the node role.
func (o *NodeOptions) Config(path string) (*appconfig.Config, error) {
	cfg, err := o.load(path)
	if err != nil {
		return nil, err
	}
	if err := cfg.ValidateNode(); err != nil {
		return nil, err
	}
	return &appconfig.Config{ComponentConfig: cfg}, nil
}

// NewNodeOptions prepares independent node options with a replaceable loader.
// A nil loader selects the process bootstrap configuration loader.
func NewNodeOptions(loadConfig func(string) (*bootstrapconfig.Config, error)) *NodeOptions {
	return &NodeOptions{bootstrapOptions: bootstrapOptions{loader: loadConfig}}
}
