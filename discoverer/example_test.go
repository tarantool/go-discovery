package discoverer_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"

	ttconfig "github.com/tarantool/go-config/v2/tarantool"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/tests/v3/integration"

	"github.com/tarantool/go-discovery/v3/discoverer"
	tcshelper "github.com/tarantool/go-tarantool/v3/test_helpers/tcs"
)

func init() {
	log.SetOutput(io.Discard)
}

func ExampleNewEtcd() {
	cluster := integration.NewLazyCluster()
	defer cluster.Terminate()

	etcd, err := clientv3.New(clientv3.Config{
		Endpoints: cluster.EndpointsGRPC(),
	})
	if err != nil {
		fmt.Println("Unable to start etcd client:", err)
		return
	}
	defer func() { _ = etcd.Close() }()

	etcddiscoverer := discoverer.NewEtcd(etcd, "foo")
	instances, err := etcddiscoverer.Discovery(context.Background())

	fmt.Println("Without keys in the prefix:")
	fmt.Println("Instances:", instances)
	fmt.Println("Error:", err)

	_, err = etcd.Put(context.Background(), "/foo/config/key", `
database:
  mode: ro
groups:
  foo:
    replicasets:
      bar:
        instances:
          zoo:
            iproto:
              advertise:
                client: localhost:3011
                peer:
                  params:
                    transport: ssl
            roles: [crud]
            labels:
              tags: "any,bar,3"
`)
	if err != nil {
		fmt.Println("Unable to put configuration into etcd:", err)
		return
	}

	instances, err = etcddiscoverer.Discovery(context.Background())

	fmt.Println("After publishing:")
	fmt.Println("Instances")
	for _, instance := range instances {
		fmt.Println("Group:", instance.Group)
		fmt.Println("Replicaset:", instance.Replicaset)
		fmt.Println("Name:", instance.Name)
		fmt.Println("Mode:", instance.Mode.String())
		fmt.Println("URI:", instance.URI)
		fmt.Println("Roles:", instance.Roles)
		fmt.Println("Labels:", instance.Labels)
	}
	fmt.Println("Error:", err)
	fmt.Println("Done.")

	// Output:
	// Without keys in the prefix:
	// Instances: []
	// Error: <nil>
	// After publishing:
	// Instances
	// Group: foo
	// Replicaset: bar
	// Name: zoo
	// Mode: ro
	// URI: [localhost:3011]
	// Roles: [crud]
	// Labels: map[tags:any,bar,3]
	// Error: <nil>
	// Done.
}

func ExampleNewTarantool() {
	tcs, err := tcshelper.Start(0)
	if err != nil {
		if errors.Is(err, tcshelper.ErrNotSupported) {
			fmt.Println("TcS is not supported:", err)
			return
		}
		log.Fatalf("Failed to start TcS: %s", err)
	}
	discoverer := discoverer.NewTarantool(tcs.Doer().(discoverer.TarantoolClient), "/foo")
	instances, err := discoverer.Discovery(context.Background())

	fmt.Println("Without keys in the prefix:")
	fmt.Println("Instances:", instances)
	fmt.Println("Error:", err)

	err = tcs.Put(context.Background(), "/foo/config/key", `
database:
  mode: ro
groups:
  foo:
    replicasets:
      bar:
        instances:
          zoo:
            iproto:
              advertise:
                client: localhost:3011
                peer:
                  params:
                    transport: ssl
            roles: [crud]
            labels:
              tags: "any,bar,3"
`)
	if err != nil {
		fmt.Println("Unable to put configuration into etcd:", err)
		return
	}

	instances, err = discoverer.Discovery(context.Background())

	fmt.Println("After publishing:")
	fmt.Println("Instances")
	for _, instance := range instances {
		fmt.Println("Group:", instance.Group)
		fmt.Println("Replicaset:", instance.Replicaset)
		fmt.Println("Name:", instance.Name)
		fmt.Println("Mode:", instance.Mode.String())
		fmt.Println("URI:", instance.URI)
		fmt.Println("Roles:", instance.Roles)
		fmt.Println("Labels:", instance.Labels)
	}
	fmt.Println("Error:", err)
	fmt.Println("Done.")
}

func ExampleNewConfig() {
	dir, err := os.MkdirTemp("", "go-discovery-config")
	if err != nil {
		fmt.Println("Unable to create a temp dir:", err)
		return
	}
	defer func() { _ = os.RemoveAll(dir) }()

	path := filepath.Join(dir, "config.yaml")
	err = os.WriteFile(path, []byte(`
database:
  mode: ro
groups:
  foo:
    replicasets:
      bar:
        instances:
          zoo:
            iproto:
              advertise:
                client: localhost:3011
            roles: [crud]
            labels:
              tags: "any,bar,3"
`), 0o644)
	if err != nil {
		fmt.Println("Unable to write a config file:", err)
		return
	}

	// The discoverer builds the configuration from the file on every
	// Discovery call. WithEnvIgnore() disables the TT_* environment
	// variables and WithoutSchema() disables the JSON schema check to keep
	// the example output independent of the environment.
	cfgdiscoverer := discoverer.NewConfig(ttconfig.New().
		WithConfigFile(path).
		WithoutSchema().
		WithEnvIgnore("TT*"))

	instances, err := cfgdiscoverer.Discovery(context.Background())

	fmt.Println("Before the file update:")
	for _, instance := range instances {
		fmt.Println("Group:", instance.Group)
		fmt.Println("Replicaset:", instance.Replicaset)
		fmt.Println("Name:", instance.Name)
		fmt.Println("Mode:", instance.Mode.String())
		fmt.Println("URI:", instance.URI)
		fmt.Println("Roles:", instance.Roles)
		fmt.Println("Labels:", instance.Labels)
	}
	fmt.Println("Error:", err)

	// The file is read again on the next call, so the update is seen
	// without re-creating the discoverer. There is no watch for the file,
	// so the update is fetched by a timer, for example with a
	// scheduler.Periodic.
	err = os.WriteFile(path, []byte(`
database:
  mode: ro
groups:
  foo:
    replicasets:
      bar:
        instances:
          zoo:
            iproto:
              advertise:
                client: localhost:3011
            roles: [crud, vshard]
            labels:
              tags: "any,bar,3"
`), 0o644)
	if err != nil {
		fmt.Println("Unable to write a config file:", err)
		return
	}

	instances, err = cfgdiscoverer.Discovery(context.Background())

	fmt.Println("After the file update:")
	for _, instance := range instances {
		fmt.Println("Group:", instance.Group)
		fmt.Println("Replicaset:", instance.Replicaset)
		fmt.Println("Name:", instance.Name)
		fmt.Println("Mode:", instance.Mode.String())
		fmt.Println("URI:", instance.URI)
		fmt.Println("Roles:", instance.Roles)
		fmt.Println("Labels:", instance.Labels)
	}
	fmt.Println("Error:", err)
	fmt.Println("Done.")

	// Output:
	// Before the file update:
	// Group: foo
	// Replicaset: bar
	// Name: zoo
	// Mode: ro
	// URI: [localhost:3011]
	// Roles: [crud]
	// Labels: map[tags:any,bar,3]
	// Error: <nil>
	// After the file update:
	// Group: foo
	// Replicaset: bar
	// Name: zoo
	// Mode: ro
	// URI: [localhost:3011]
	// Roles: [crud vshard]
	// Labels: map[tags:any,bar,3]
	// Error: <nil>
	// Done.
}

func ExampleNewEtcd_cancelled() {
	cluster := integration.NewLazyCluster()
	defer cluster.Terminate()

	etcd, err := clientv3.New(clientv3.Config{
		Endpoints: cluster.EndpointsGRPC(),
	})
	if err != nil {
		fmt.Println("Unable to start etcd client:", err)
		return
	}
	defer func() { _ = etcd.Close() }()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	etcddiscoverer := discoverer.NewEtcd(etcd, "foo")
	instances, err := etcddiscoverer.Discovery(ctx)

	fmt.Println(instances)
	fmt.Println(err)
	fmt.Println("Done.")

	// Output:
	// []
	// context canceled
	// Done.
}
