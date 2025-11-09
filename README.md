# Zero gRPC Client Library

This module packages the master-data gRPC client used across Zero services. It wraps the generated protobuf client with convenience helpers for streaming calls, UUID conversion, and an optional in-process cache for master-data lookups.

## Layout

- `pkg/grpc_client/master_data_client.go` – unified client + singleton cache implementation (exposes all public APIs).
- `pkg/grpc_client/proto/master_data` – protobuf contract and generated stubs.

## Usage

```go
import (
    "context"

    "github.com/gofiber/fiber/v2"
    grpcclient "github.com/zerofriction/grpc-client/pkg/grpc_client"
    "github.com/zerofriction/grpc-client/pkg/grpc_client/proto/master_data"
    "google.golang.org/grpc"
)

func initMasterData(ctx context.Context, conn *grpc.ClientConn, router fiber.Router) (grpcclient.GrpcClientMasterData, error) {
    client := grpcclient.NewMasterDataClient(master_data.NewMasterDataClient(conn), ctx)

    if err := client.InitFiberRoute(grpcclient.WithFiberRoute(router, "/internal/master-data/reload")); err != nil {
        return nil, err
    }

    return client, nil
}

func exampleLookups(client grpcclient.GrpcClientMasterData) error {
    provinces, err := client.Provinces()
    if err != nil {
        return err
    }

    // Use cached map...
    _ = provinces

    // Reach through to live RPCs when needed
    brand, err := client.GetBrandById(uuid.MustParse("de305d54-75b4-431b-adb2-eb6b9e546013"))
    if err != nil {
        return err
    }
    _ = brand
    return nil
}
```

Calling `InitFiberRoute` without options still preloads the cache; passing `WithFiberRoute` registers a webhook that you can secure (e.g., behind an internal network or auth middleware) to trigger `ReloadCache()` on demand.

Consumers should ensure the underlying `*grpc.ClientConn` is configured with the correct endpoints and credentials. The cache helper loads provinces, districts, and sub-districts once and keeps them in-memory for fast lookup. Use `ReloadCache()` if you need a fresh snapshot or trigger the Fiber webhook you registered.

> **Note:** Run `protoc` with the included `master_data.proto` if the upstream contract changes.
