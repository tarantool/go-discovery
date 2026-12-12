package discoverer_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-config/v2"
	ttconfig "github.com/tarantool/go-config/v2/tarantool"

	"github.com/tarantool/go-discovery/v3"
	"github.com/tarantool/go-discovery/v3/discoverer"
)

var _ discovery.Discoverer = discoverer.NewConfig(nil)

// mockConfigBuilder is a mock implementation of the discoverer.ConfigBuilder
// interface. It counts the number of Build calls and keeps the last context
// passed to it.
type mockConfigBuilder struct {
	cfg     config.Config
	err     error
	calls   int
	lastCtx context.Context
}

func (m *mockConfigBuilder) Build(ctx context.Context) (config.Config, error) {
	m.calls++
	m.lastCtx = ctx
	if m.err != nil {
		return config.Config{}, m.err
	}
	return m.cfg, nil
}

// writeConfigFiles writes the provided config values as YAML files named
// config0.yaml, config1.yaml and so on into the provided directory. The
// go-config directory collector reads the files sorted by name, so the
// sources are merged in the same order as the values.
func writeConfigFiles(t *testing.T, dir string, values []string) {
	t.Helper()

	for i, value := range values {
		path := filepath.Join(dir, fmt.Sprintf("config%d.yaml", i))
		err := os.WriteFile(path, []byte(value), 0o644)
		require.NoError(t, err)
	}
}

// newFileDiscoverer creates a discoverer reading the first config file
// written by writeConfigFiles() from the provided directory.
//
// WithoutSchema() disables the JSON schema check since the test configs
// are not always valid for the newest Tarantool schema, WithEnvIgnore()
// disables the TT_* environment variables to keep the results independent
// of the test environment.
func newFileDiscoverer(dir string) *discoverer.Config {
	return discoverer.NewConfig(ttconfig.New().
		WithConfigFile(filepath.Join(dir, "config0.yaml")).
		WithoutSchema().
		WithEnvIgnore("TT*"))
}

// newDirDiscoverer creates a discoverer reading all config files written by
// writeConfigFiles() from the provided directory. It is built the same way
// as newFileDiscoverer().
func newDirDiscoverer(dir string) *discoverer.Config {
	return discoverer.NewConfig(ttconfig.New().
		WithConfigDir(dir).
		WithoutSchema().
		WithEnvIgnore("TT*"))
}

// emptyConfig builds an empty Tarantool configuration to be returned by a
// mock builder.
func emptyConfig(t *testing.T) config.Config {
	t.Helper()

	cfg, err := ttconfig.New().WithoutSchema().Build(context.Background())
	require.NoError(t, err)
	return cfg
}

func TestConfig_Discovery_nil_builder(t *testing.T) {
	cd := discoverer.NewConfig(nil)

	instances, err := cd.Discovery(context.Background())
	require.Error(t, err)
	assert.Nil(t, instances)
	assert.ErrorIs(t, err, discoverer.ErrMissingBuilder)
}

func TestConfig_Discovery_build_error(t *testing.T) {
	builder := &mockConfigBuilder{
		err: fmt.Errorf("build error"),
	}

	cd := discoverer.NewConfig(builder)

	instances, err := cd.Discovery(context.Background())
	require.Error(t, err)
	assert.Nil(t, instances)
	assert.ErrorContains(t, err, "failed to build tarantool config")
	assert.ErrorContains(t, err, "build error")
}

func TestConfig_Discovery_cancelled_context(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	builder := &mockConfigBuilder{}

	cd := discoverer.NewConfig(builder)

	instances, err := cd.Discovery(ctx)
	require.Error(t, err)
	assert.Nil(t, instances)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, 0, builder.calls)
}

func TestConfig_Discovery_passes_context(t *testing.T) {
	builder := &mockConfigBuilder{cfg: emptyConfig(t)}

	cd := discoverer.NewConfig(builder)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	_, err := cd.Discovery(ctx)
	require.NoError(t, err)

	assert.True(t, ctx == builder.lastCtx)
}

func TestConfig_Discovery_builds_on_every_call(t *testing.T) {
	builder := &mockConfigBuilder{cfg: emptyConfig(t)}

	cd := discoverer.NewConfig(builder)

	for range 2 {
		instances, err := cd.Discovery(context.Background())
		require.NoError(t, err)
		assert.Empty(t, instances)
	}
	assert.Equal(t, 2, builder.calls)
}

func TestConfig_Discovery_file(t *testing.T) {
	cases := getDiscoveryCases()
	for _, tc := range cases {
		// A single file cannot hold several values, and go-config rejects
		// an empty config file while a directory collector skips it.
		if len(tc.Values) != 1 || tc.Values[0] == "" {
			continue
		}

		t.Run(tc.Name, func(t *testing.T) {
			dir := t.TempDir()
			writeConfigFiles(t, dir, tc.Values)

			cd := newFileDiscoverer(dir)

			instances, err := cd.Discovery(context.Background())
			if tc.Err != "" {
				require.Error(t, err)
				assert.ErrorContains(t, err, tc.Err)
			} else {
				require.NoError(t, err)
				assert.ElementsMatch(t, tc.Expected, instances)
			}
		})
	}
}

func TestConfig_Discovery_dir(t *testing.T) {
	cases := getDiscoveryCases()
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			dir := t.TempDir()
			writeConfigFiles(t, dir, tc.Values)

			cd := newDirDiscoverer(dir)

			instances, err := cd.Discovery(context.Background())
			if tc.Err != "" {
				require.Error(t, err)
				assert.ErrorContains(t, err, tc.Err)
			} else {
				require.NoError(t, err)
				assert.ElementsMatch(t, tc.Expected, instances)
			}
		})
	}
}

func TestConfig_Discovery_picks_up_file_changes(t *testing.T) {
	dir := t.TempDir()
	writeConfigFiles(t, dir, []string{`groups:
  foo:
    replicasets:
      bar:
        instances:
          zoo: {}
`})

	cd := newFileDiscoverer(dir)

	instances, err := cd.Discovery(context.Background())
	require.NoError(t, err)
	assert.ElementsMatch(t, []discovery.Instance{
		{
			Group:      "foo",
			Replicaset: "bar",
			Name:       "zoo",
			Mode:       discovery.ModeRW,
		},
	}, instances)

	// The file is read again on the next call, so a new instance is seen
	// without re-creating the discoverer.
	writeConfigFiles(t, dir, []string{`groups:
  foo:
    replicasets:
      bar:
        instances:
          zoo: {}
          car: {}
`})

	instances, err = cd.Discovery(context.Background())
	require.NoError(t, err)
	assert.ElementsMatch(t, []discovery.Instance{
		{
			Group:      "foo",
			Replicaset: "bar",
			Name:       "zoo",
			Mode:       discovery.ModeRO,
		},
		{
			Group:      "foo",
			Replicaset: "bar",
			Name:       "car",
			Mode:       discovery.ModeRO,
		},
	}, instances)
}

func TestConfig_Discovery_dir_merge_order(t *testing.T) {
	dir := t.TempDir()
	writeConfigFiles(t, dir, []string{
		`groups:
  foo:
    replicasets:
      bar:
        instances:
          zoo:
            roles:
            - first
`,
		`groups:
  foo:
    replicasets:
      bar:
        instances:
          zoo:
            roles:
            - second
`,
	})

	cd := newDirDiscoverer(dir)

	// The directory collector reads the files sorted by name, so the keys
	// of config1.yaml override the keys of config0.yaml.
	instances, err := cd.Discovery(context.Background())
	require.NoError(t, err)
	assert.ElementsMatch(t, []discovery.Instance{
		{
			Group:      "foo",
			Replicaset: "bar",
			Name:       "zoo",
			Mode:       discovery.ModeRW,
			Roles:      []string{"second"},
		},
	}, instances)
}

func TestConfig_Discovery_env_vars(t *testing.T) {
	dir := t.TempDir()
	writeConfigFiles(t, dir, []string{`
database:
  mode: "ro"
groups:
  foo:
    replicasets:
      bar:
        instances:
          zoo: {}
`})

	// The TT_* environment variables are a source of the configuration and
	// they override the config file values.
	t.Setenv("TT_DATABASE_MODE", "rw")

	cd := discoverer.NewConfig(ttconfig.New().
		WithConfigDir(dir).
		WithoutSchema())

	instances, err := cd.Discovery(context.Background())
	require.NoError(t, err)
	assert.ElementsMatch(t, []discovery.Instance{
		{
			Group:      "foo",
			Replicaset: "bar",
			Name:       "zoo",
			Mode:       discovery.ModeRW,
		},
	}, instances)
}

func TestConfig_Discovery_missing_file(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.yaml")

	cd := discoverer.NewConfig(ttconfig.New().
		WithConfigFile(path).
		WithoutSchema().
		WithEnvIgnore("TT*"))

	instances, err := cd.Discovery(context.Background())
	require.Error(t, err)
	assert.Nil(t, instances)
	assert.ErrorContains(t, err, "failed to build tarantool config")
}

func TestConfig_Discovery_invalid_file(t *testing.T) {
	dir := t.TempDir()
	writeConfigFiles(t, dir, []string{"- foo\n2"})

	cd := newFileDiscoverer(dir)

	instances, err := cd.Discovery(context.Background())
	require.Error(t, err)
	assert.Nil(t, instances)
	assert.ErrorContains(t, err, "failed to build tarantool config")
}
