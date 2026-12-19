# WireSocket workerd runtime

Prebuilt workerd for WireSocket Worker Clusters, with a small native patch for
bounded authorization freshness during control-plane partitions.

## Runtime

- Upstream: Cloudflare workerd `v1.20261216.1`.
- Source: `7eef6fae3a32acd7063619ef211bb18420e31c48`.
- Platforms: Linux amd64 and arm64.
- Distribution: `ghcr.io/trueparser/workerd-runtime`.
- License: Apache-2.0; upstream workerd and its dependencies retain their notices.

WireSocket deploys an immutable image digest. Customer Machines pull this image;
they do not compile workerd or require Bazel or a build Machine.

## Native authorization patch

When `WORKERD_CLUSTER_AUTHORIZATION=required`, the existing native lease thread
verifies the pool and Worker epochs against their own Kubernetes Deployment.
It uses the projected service-account token and Kubernetes trust root.

The last positive proof expires after 4,750 milliseconds, measured from the
start of the metadata request using a monotonic clock. Expiry invokes workerd's
native process fence without waiting for Kubernetes supervision or its storage
lease. Missing authority prevents startup. Credentials remain outside applications.

This patch adds no service, process supervisor, storage implementation or
application compiler. Native workerd continues owning object storage and queues.
Automatic pool scaling retains at least one warm Pod; explicit Stop is separate.

## Qualification

The first release was tested on Ubuntu 24.04/26.04 amd64 and Ubuntu 26.04 arm64.
With K3s supervision paused and Kubernetes authority blocked, all tested native
processes exited within five seconds. Committed D1/KV/R2 data and interrupted
queue messages recovered from Organization-owned S3-compatible storage.

Native lease regressions, queue delivery/retry/dead-letter tests, full-shard
backpressure and retention checks are separate from application acceptance.
Retention tests use upstream's test clock rather than elapsed wall-clock days.

## Build and maintenance

The manual Native workflow checks out the pinned upstream source, applies the
three files in `runtime/`, runs native lease tests and builds both architectures.
Bazel is a maintainer release dependency only. No application code is built here.

The first Promotion workflow copies already qualified executable layers and
adds public release metadata. It does not compile or modify the executable.
Its temporary registry credential is removed after promotion.

WireSocket integration and deployment policy are maintained in TrueOps.
This repository contains only the native patch and release workflow.
