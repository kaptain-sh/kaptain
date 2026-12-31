<h1 align="center">
  <img alt="Kaptain" src="docs/brand/banner/kaptain-banner.gif" width="900">
</h1>

Kaptain is a Kubernetes node autoscaler written in Rust. When Pods cannot
be scheduled, Kaptain works out what capacity is missing and provisions
nodes that fit the workload.

Kaptain is in early development. The current provider launches Amazon Linux
2023 (AL2023) nodes on AWS. Longer-term goals include a common provisioning
model across clouds, CPU performance-aware instance selection, and custom
placement policies.

## How it works

1. **Define the available capacity.** A [NodePool](config/samples/nodepool.yaml)
   sets requirements and limits. It references an
   [AWSNodeTemplate](config/samples/awsnodetemplate.yaml) that resolves
   networking, AMIs, the instance profile, and disk configuration.
2. **Plan new nodes.** Kaptain accounts for existing and in-flight capacity,
   then packs remaining unschedulable Pods onto candidate nodes. It creates
   one `NodeInstance` per planned node.
3. **Launch and track each node.** The AWS provider requests an instance
   through EC2 Fleet. Kaptain matches the Kubernetes Node by `providerID`,
   tracks registration and readiness, and handles draining and instance
   termination on deletion.

The [AWSCommitment API](crates/kaptain-api/src/aws/v1alpha1/commitment.rs)
is defined, but commitments do not yet influence instance selection.

## Getting started

[Run Kaptain locally with Kind and Cloudemu](docs/development.md#local-development-with-cloudemu)
to try template resolution without an AWS account. Cloudemu uses real Kind
workers by default and supports KWOK for simulated Nodes.

## Contributing

- [Developer guide](docs/development.md) — build, test, and generate CRDs.
- [Rust project standards](docs/rust-project-standards.md) — module boundaries and API conventions.
- [Contribution guide](CONTRIBUTING.md) — report issues and submit changes.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
