# Viper Topology Provider

The Viper topology provider allows you to work with Tarantool configuration and retrieve topology from all sources, [which are supported by Viper in file formats](https://github.com/spf13/viper?tab=readme-ov-file#what-is-viper).

There are 2 supported configuration formats: moonlibs and tarantool3.

For a Tarantool 3 cluster config the provider finds storages as Tarantool does
when it configures vshard: a replicaset of any group is a storage if its
`sharding.roles` include `storage`. An instance is connected to by its
`iproto.advertise.sharding` URI, `iproto.advertise.peer` if the former is not
set, or else the first `iproto.listen` URI a client can connect to. Options are
inherited from the replicaset, group and global scopes, and `{{ instance_name }}`,
`{{ replicaset_name }}` and `{{ group_name }}` are substituted. The router
connects with `Config.User` and `Config.Password`, not with the advertised login.
## Examples

### ETCD v3
```go
import (
	"context"
        "github.com/spf13/viper"
	_ "github.com/spf13/viper/remote" // dont forget to import remote pkg for viper remote
        vprovider "github.com/tarantool/go-vshard-router/v2/providers/viper"
)

// ...
ctx := context.TODO()
key := "/myapp"
etcdViper := viper.New()
err = etcdViper.AddRemoteProvider("etcd3", "http://127.0.0.1:2379", key)
if err != nil {
	panic(err)
}

etcdViper.SetConfigType("yaml")
err = etcdViper.ReadRemoteConfig()
if err != nil {
panic(err)
}

provider := vprovider.NewProvider(ctx, etcdViper, vprovider.ConfigTypeTarantool3)

/// ...
```

Check more config examples in test dir or inside provider_test.go