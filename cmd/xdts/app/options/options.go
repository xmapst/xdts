// Package options loads and validates role bootstrap settings.
package options

import bootstrapconfig "xdts.io/mysql/internal/config"

type bootstrapOptions struct {
	loader func(string) (*bootstrapconfig.Config, error)
}

func (o *bootstrapOptions) load(path string) (*bootstrapconfig.Config, error) {
	if o.loader == nil {
		return bootstrapconfig.Load(path)
	}
	return o.loader(path)
}
