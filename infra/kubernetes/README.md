# Local Kubernetes demo

The runner creates and deletes one local ARM64 kind cluster. It builds the repository's application image, loads it into the node, and uses the Helm chart to exercise API, worker and database recovery with synthetic jobs. The regular Compose container, database files, and kubeconfig remain outside the demo.

## Prerequisites

Use Docker Desktop's local `desktop-linux` engine and its ARM64 `kubectl` v1.36 client. The runner uses kind 0.33.0 and Helm 4.3.2 from their versioned directories under `~/.local/opt`. Verify the release archives against [tools.json](tools.json) before installing a binary. Keep the existing default tools.

The runner builds the node with kind's official ARM64 base at its pinned manifest digest. It verifies the upstream Kubernetes server archive against the pinned SHA-512 and checks the resulting local image ID and running server version. Kind v0.33.0 publishes Kubernetes v1.36.4, which is affected by CVE-2026-2270. This demo uses the patched v1.36.7 release on the same minor version. Review the advisories and pins before changing the version. [kind v0.33.0](https://github.com/kubernetes-sigs/kind/releases/tag/v0.33.0) · [Kubernetes v1.36.7](https://github.com/kubernetes/kubernetes/releases/tag/v1.36.7) · [Security advisory](https://github.com/kubernetes/kubernetes/issues/142097)

## Run the verification

Use the locked Python environment and a cached ARM64 `postgres:18-alpine` image for the isolated disk probe, which runs only `df`. The cluster uses its own digest-pinned PostgreSQL image. The runner requires 15 GiB free on the host and in the Docker VM, an ARM64 VM with at least 6 GiB RAM, and a local Buildx driver. Lint and render work without Docker access.

```sh
uv run --locked --no-sync python -B -m scripts.test_kind_stack --render-only
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 uv run --locked --no-sync python -B -m scripts.test_kind_stack
```

The cold run downloads the Kubernetes ARM64 server archive from the URL in `tools.json`. The runner accepts `--archive /absolute/path/to/kubernetes-server-linux-arm64.tar.gz` for a previously downloaded copy and verifies the checksum again. It takes a Docker resource inventory before starting. Docker network and base/dependency image caches can remain after the run.

## Release order and recovery

1. The runner generates a unique name, verifies the node and its loopback API endpoint, and creates a namespace with the restricted Pod Security standard and an ownership label. All commands use the dedicated kubeconfig and context. It checks the namespace UID before changes and validates the chart against the server.
2. The database release starts one PostgreSQL StatefulSet with a 2 GiB node-local claim. The process runs as UID 70 with writable mounts for its data, socket, and temporary files. The runner verifies the bound claim and physical volume before using the Pod's PostgreSQL socket. It checks the live system identifier inside the bootstrap transaction and creates two SCRAM roles. Kubernetes receives credentials on stdin, and the chart references only Secret names.
3. The migration Job uses `integration_migrator`, which owns the new schema objects. It commits Alembic and table grants together and checks the revision through a fresh connection. The runner checks completion and the committed revision before creating the workload release. Further Pod starts use an init container to check the revision with the normal runtime role. The API and worker share `integration_app`, which has only the SQL permissions their queue operations and readiness require.
4. The API and worker run as UID 10001 with a read-only root, dropped capabilities, and no mounted service-account token. Kubernetes probes the API process and database readiness separately. The worker can wait through a database outage and takes up abandoned work after lease expiry. DB and API Services are internal. The runner forwards only the API to a dynamically assigned IPv4 loopback port. Network Policies limit database access to the assigned workloads and allow DNS. The runner verifies both accepted and denied network traffic.
5. Scale the database down and up only in the verified namespace. Its replacement must bind the existing claim and report the same PostgreSQL system identifier. Replace Pods and verify a job's committed result survives. The Helm rollback rehearsal changes workload settings while the schema stays fixed. Alembic downgrade would discard execution state and is outside this procedure.

The test runner owns the port-forward subprocess and terminates it when the test ends. Cleanup verifies the exact kind node and deletes the named cluster using its own kubeconfig. If ownership verification fails, use the reported run name and inspect the resource's identity before intervening. Keep existing Docker containers, volumes and networks intact.

This single node demonstrates persistence across Pod replacement on the same node. Deleting the node disposes of its data. The cluster uses synthetic records, private network routing, and SCRAM. PostgreSQL TLS, encrypted Secret storage, external backups, and high availability are outside this exercise. The queue prevents a stale lease holder from saving an outcome, while a stalled worker can repeat a handler after lease expiry. No metrics endpoints or external listeners are enabled.
