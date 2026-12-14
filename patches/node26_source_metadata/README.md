# Node.js 26 source-package metadata

Upstream now accepts and reads `nodeVersion: "26"` in source-package metadata.
Its parser, serializer, and supported-version check cover Node.js 26.
Existing version values keep their meaning. No data migration is required.

The metadata does not install Node.js or select an executable. A self-hosted
deployment uses its installed Node runtime for local actions. The maintained
[local executor](../local_node_executor_resilience/README.md) selects `node`
from `PATH`. Its deployment-wide version pin and startup check are separate
from this metadata change. Applications cannot select different local binaries
through source-package metadata.

Install a backend that recognizes the new value before deploying functions
whose source metadata declares Node.js 26. An older backend cannot read source
records containing the new value, so replacing that backend is not a transparent
rollback after those records have been written.

Deployments using the [Wasm patch](../static_hermes_wasm_udfs/README.md) also need
its matching source-identity handling.
