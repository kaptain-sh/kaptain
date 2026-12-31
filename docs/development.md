# Developer guide

Run commands from the Kaptain workspace root unless a step names another
repository. See [CONTRIBUTING.md](../CONTRIBUTING.md) for the PR process.

## Build and check the CLI

Install Git, [Rust](https://rustup.rs/), a C compiler, and a linker
(`build-essential` on Debian or Ubuntu). [rust-toolchain.toml](../rust-toolchain.toml)
selects stable Rust with rustfmt and Clippy. Keep the minimum Rust version in
[Cargo.toml](../Cargo.toml) and the [CI toolchain](../.github/workflows/presubmit.yml)
in sync.

Check the binary without a cluster or cloud credentials.

```sh
cargo build --locked --jobs 1 -p kaptain
cargo run --locked --jobs 1 -p kaptain -- --version
```

## Local development with Cloudemu

Install Docker, kind, kubectl, [RKO](https://github.com/kaptain-sh/rko), OpenSSL, and jq.
Cloudemu supplies the AWS endpoints and profile. No AWS credentials are needed.

### 1. Select the cluster in both terminals

You can reuse your own Kind development cluster with one control plane. Set
`KUBECONFIG` to the absolute path of its kubeconfig. This example uses a
cluster named `kind`, so the expected context is `kind-kind`.

```sh
export KIND_CLUSTER_NAME=kind
kubectl config current-context
```

For a different name, set `KIND_CLUSTER_NAME` in both terminals and check for
`kind-<name>`. Set `clusterName` in the [dev manifest](../config/dev/kaptain-kind.yaml)
to that cluster name. In the [template sample](../config/samples/awsnodetemplate.yaml),
set both `kaptain.sh/discovery` tags to the same name and `role` to `<name>-node`.

### 2. Start Cloudemu

From the [Cloudemu repository](https://github.com/kaptain-sh/cloudemu/tree/development/kaptain-dev#start-cloudemu-once),
start the worker controller and leave it running in the first terminal.

```sh
./kaptain-dev/dev.sh up
```

By default, the controller creates privileged Kind workers on the Docker host.
Use a trusted image on Linux with Go 1.25+, `flock`, and Docker support for
`image save --platform`. To simulate Nodes and Pod status with KWOK instead,
start Cloudemu with `./kaptain-dev/dev.sh up --kwok`. Choose one backend per cluster.

### 3. Deploy Kaptain and check template resolution

In the second terminal, run the Kaptain script to install the CRDs, configure
the [Node status webhook](../config/dev/kaptain-webhook.yaml) and deploy the
controller with RKO. Repeat this command after Kaptain code changes.

```sh
./hack/local-kind-dev.sh up
```

Replace `ami-placeholder` with the AMI ID from Cloudemu as you apply the
sample. This leaves the local file unchanged.

```sh
ami=$(kubectl -n kaptain-system get configmap kaptain-dev-fixtures \
  -o jsonpath='{.data.aws\.json}' | jq -er '.amiId') &&
  sed "s/ami-placeholder/$ami/" config/samples/awsnodetemplate.yaml | kubectl apply -f -
kubectl wait --for=condition=Ready awsnodetemplate/aws-default --timeout=120s
kubectl get awsnodetemplate aws-default -o yaml
```

If the wait times out, check `status.conditions` for subnet, security group,
AMI, instance profile, or block device errors. This check only resolves the
template. Provisioning also requires an eligible NodePool and unschedulable Pods.

### 4. Clean up

Remove any test workloads and pools first. Delete the sample while Kaptain
is still running so it can finish cleanup.

```sh
kubectl delete awsnodetemplate aws-default
```

Follow the [Cloudemu shutdown order](https://github.com/kaptain-sh/cloudemu/tree/development/kaptain-dev#stop-the-environment)
for the selected backend. Run each script from its own repository root.

- **Kind workers** — Press Ctrl-C in the first terminal. Keep Kaptain running
  while `./kaptain-dev/dev.sh down` waits for the workers to drain, then run
  `./hack/local-kind-dev.sh down`.
- **KWOK** — Run `./hack/local-kind-dev.sh down` first, then `./kaptain-dev/dev.sh down`.

Both paths leave the Kind cluster and Kaptain CRDs in place.

## Checks and tests

Run the checks relevant to your change. Replace `config::tests` with the
module or test name you want to run.

```sh
cargo fmt --all -- --check
cargo test --locked --jobs 1 -p kaptain --lib config::tests -- --test-threads=1
cargo test --locked --jobs 1 -p kaptain-api --test api_schema -- --test-threads=1
```

See [presubmit](../.github/workflows/presubmit.yml) for the full CI checks.
[Client tests](../kaptain/tests/clients.rs) require credentials and are opt-in.

## CRD manifests

[crdgen](../crates/api/src/bin/crdgen.rs) generates [config/crd](../config/crd)
from the [core types](../crates/api/src/core/v1alpha1) and
[AWS types](../crates/api/src/aws/v1alpha1). After changing a type,
regenerate the manifests and check for drift.

```sh
cargo run --locked --jobs 1 --bin crdgen
cargo run --locked --jobs 1 --bin crdgen -- --check
```

Use `-- --output-dir PATH` to generate into another directory. Commit generated
YAML with the corresponding Rust definitions and update affected
[samples](../config/samples). Do not edit generated manifests by hand.

## AWS CPU performance data

The bundled [aws_cpu_normalization.json](../kaptain/data/aws_cpu_normalization.json)
stores per-vCPU throughput relative to `m5` (`1.0`). Use a lowercase AWS instance
family or exact instance type as the key. Exact matches take precedence. The
validation tests require a nonempty `cpuModel` and a positive finite `ratio`
for each entry. After editing the file, run the tests and rebuild Kaptain.

```sh
cargo test --locked --jobs 1 -p kaptain --lib providers::aws::instance_type::cpu_normalization::tests -- --test-threads=1
```

### Enable CPU normalization

The [Kind manifest](../config/dev/kaptain-kind.yaml) deploys `cpu-normalization`
as UID 0 with the NRI directory mounted read-only. It stays idle by default.
Use fresh nodes with containerd, external NRI connections and systemd cgroup v2.
Uncomment `cpuNormalizationBaseline` and both `pod-cgroups` blocks before deployment.
Verify the host path points to the node's kubepods slice. This grants the CPU
container write access to that subtree. Replace nodes previously normalized
through OCI adjustments to avoid scaling existing quotas twice.
