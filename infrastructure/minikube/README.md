# Local prototype infrastructure

See [the Minikube guide](../../docs/minikube.md) for setup, the paired MAP/VARIANT
experiment, resource budgets, storage lifetime and result interpretation.

The public entry point is `scripts/infra/minikube-prototype`. The Dockerfile builds
an OSS Spark image with the matching Iceberg runtime and the existing generator
JAR. Generated manifests, build context and results stay under ignored `build/`.
