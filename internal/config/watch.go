package config

import (
	"log/slog"

	"github.com/knadh/koanf/providers/file"
)

// WatchLevel only applies a valid local log threshold. Tasks remain under
// manager revision control and file changes cannot alter active topology.
func (c *Config) WatchLevel(apply func(string)) (func(), error) {
	if c.FilePath == "" {
		return func() {}, nil
	}
	provider := file.Provider(c.FilePath)
	err := provider.Watch(func(_ any, err error) {
		if err != nil {
			slog.Warn("configuration watcher stopped")
			return
		}
		next, err := Load(c.FilePath)
		if err != nil || next.KindMeta.GetKind() != c.KindMeta.GetKind() {
			slog.Warn("invalid configuration reload ignored")
			return
		}
		apply(next.Log.GetLevel())
		slog.Info("log threshold updated", slog.String("log_level", next.Log.GetLevel()))
	})
	if err != nil {
		return nil, err
	}
	return func() { _ = provider.Unwatch() }, nil
}
