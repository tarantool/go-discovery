package discoverer

import (
	"context"
	"errors"
	"fmt"

	"github.com/tarantool/go-config/v2"
	"github.com/tarantool/go-discovery/v3"
)

// ConfigBuilder is the interface required to build a Tarantool
// configuration from a set of configured sources. It is implemented by the
// *tarantool.Builder of the go-config library, where the tarantool package
// is github.com/tarantool/go-config/v2/tarantool, usually aliased as
// ttconfig to not clash with the go-tarantool package. The builder
// supports a single config file, a directory of config files, a
// centralized storage and the TT_* environment variables. Any other
// go-config source needs a custom implementation of the interface since
// the go-config config.Builder.Build() returns a slice of errors.
type ConfigBuilder interface {
	// Build builds the configuration from all configured sources.
	Build(ctx context.Context) (config.Config, error)
}

// ErrMissingBuilder is an error that tells that the provided
// ConfigBuilder is nil.
var ErrMissingBuilder = errors.New("a config builder is missing")

// Config discovers a list of instance configurations from a Tarantool
// configuration built by a [ConfigBuilder]. Unlike [Storage], it is not
// bound to a centralized storage and can retrieve the configuration from
// a config file, a directory of config files or the TT_* environment
// variables.
//
// The configuration is built again on every [Config.Discovery] call, so
// the changes in the underlying sources are picked up on the next
// discovery. The sources are not watched, so use a scheduler.Periodic of
// the scheduler subpackage to call [Config.Discovery] by a timer and get
// the update events on the file changes. Use [NewCache] to keep a single
// result instead of re-reading the sources.
//
// The builder is used as provided. By default the go-config builder checks
// the configuration against the JSON schema of the newest embedded
// Tarantool version and reads the TT_* environment variables, so call
// WithoutSchema() or WithSchemaVersion() on the builder to allow
// non-standard keys and WithEnvIgnore() to disable the environment.
//
// A Config does not change its own state, but it calls the builder on
// every [Config.Discovery] call, so it is safe for concurrent use only if
// the provided [ConfigBuilder] is safe to call concurrently.
type Config struct {
	// builder is a Tarantool configuration builder.
	builder ConfigBuilder
}

// NewConfig creates a new discoverer that retrieves instance
// configurations from a Tarantool configuration built by the provided
// builder. For example, a configuration can be read from a config file,
// with the go-config tarantool package aliased as ttconfig:
//
//	import ttconfig "github.com/tarantool/go-config/v2/tarantool"
//
//	d := discoverer.NewConfig(
//		ttconfig.New().WithConfigFile("config.yaml"),
//	)
//
// If builder is nil, the returned discoverer fails with
// [ErrMissingBuilder] on any [Config.Discovery] call.
func NewConfig(builder ConfigBuilder) *Config {
	return &Config{
		builder: builder,
	}
}

// Discovery builds the configuration and retrieves a list of instance
// configurations from it.
//
// Note: the method may be called concurrently only if the Build() method of
// the provided [ConfigBuilder] is safe to call concurrently.
func (d *Config) Discovery(ctx context.Context) ([]discovery.Instance, error) {
	if d.builder == nil {
		return nil, ErrMissingBuilder
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	cfg, err := d.builder.Build(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to build tarantool config: %w", err)
	}

	return extractInstances(cfg)
}
