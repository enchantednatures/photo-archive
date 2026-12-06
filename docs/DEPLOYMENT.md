# Deployment Guide

Complete guide for deploying photo-archive to Kubernetes using Knative Serving and FluxCD GitOps.

> **About Template Variables**: This is a template file that uses Liquid syntax for variables like `photo-archive`. During project generation with `cargo-generate`, these placeholders are replaced with your actual project values. The generated documentation will contain your specific project name instead of the template variable.

## About Project Naming

### Template Variable: `project_name`

When generating a project from this template, you'll be prompted for a `project_name`. This name is automatically normalized to follow platform-specific conventions:

- **Kubernetes Resources** (Knative Services, ConfigMaps, Secrets): Uses **kebab-case** (hyphens)
  - Example: `my-service`, `user-api`, `payment-processor`
  - Kubernetes DNS names require hyphens, not underscores
  
- **Rust Crate** (Cargo.toml): Uses **snake_case** (underscores)
  - Example: `my_service`, `user_api`, `payment_processor`
  - Rust convention for package names

- **Docker Images**: Uses **kebab-case** (hyphens) to match Kubernetes names
  - Example: `ghcr.io/org/my-service:latest`

**What You Input**: When running `cargo generate`, you can provide `project_name` in any format:
- `my-service` (hyphens)
- `my_service` (underscores)  
- `myservice` (single word)

**Template Normalization**: The template automatically converts your input:
- `photo-archive` → Forces kebab-case for Kubernetes/Docker
- `photo_archive` → Automatically converted to snake_case for Rust

**Why This Matters**: Kubernetes Service names **cannot** contain underscores in their names. Using underscores will cause `ImagePullBackOff` errors because the image tag won't match the service name. The template handles this normalization automatically.

> **For Detailed Information**: Naming is normalized at generation time: Rust uses underscores, Kubernetes and Docker use hyphens. See the naming checks in `.github/workflows/naming-convention-tests.yaml` in the template repository.

## Table of Contents

- [About Project Naming](#about-project-naming)
- [Prerequisites](#prerequisites)
- [Local Testing](#local-testing)
- [Manual Kubernetes Deployment](#manual-kubernetes-deployment)
- [FluxCD GitOps Deployment](#fluxcd-gitops-deployment)
- [Post-Deploy Verification (Cluster Smoke)](#post-deploy-verification-cluster-smoke)
- [Environment-Specific Deployment](#environment-specific-deployment)
- [Rollback Procedures](#rollback-procedures)

- [Traffic Splitting](#traffic-splitting)

- [Monitoring Deployments](#monitoring-deployments)

---

## Prerequisites

### Required Software

| Software | Version | Purpose |
|----------|---------|---------|
| kubectl | 1.24+ | Kubernetes CLI |
| Knative Serving | 1.12+ | Serverless platform |

| FluxCD CLI | 2.0+ | GitOps tool |
| Docker | 20.10+ | Container build |
| helm | 3.x+ | Package manager (optional) |

### Kubernetes Cluster

**Recommended for Production**:
- EKS (AWS), GKE (Google), AKS (Azure)
- 3+ nodes for high availability
- 8+ GB RAM per node
- 50+ GB storage

**For Development/Testing**:
- Kind (Kubernetes in Docker)
- Minikube
- Local development cluster


### Install Knative Serving

```bash
# Install Knative Serving with Kourier networking
kubectl apply -f https://github.com/knative/serving/releases/download/knative-v1.12.0/serving-crds.yaml
kubectl apply -f https://github.com/knative/serving/releases/download/knative-v1.12.0/serving-core.yaml
kubectl apply -f https://github.com/knative/net-kourier/releases/download/knative-v1.12.0/kourier.yaml

# Configure Kourier as default ingress
kubectl patch configmap/config-network \
  --namespace knative-serving \
  --type merge \
  --patch '{"data":{"ingress.class":"kourier.ingress.networking.knative.dev"}}'

# Verify installation
kubectl get pods -n knative-serving
```


### Install FluxCD

```bash
# Install FluxCD CLI
curl -s https://fluxcd.io/install.sh | sudo bash

# Verify installation
flux --version

# Bootstrap FluxCD in your cluster
flux bootstrap github \
  --owner=your-org \
  --repo=your-repo \
  --personal \
  --path=clusters/production
```

---

## Local Testing

Before deploying to Kubernetes, test locally:

### 1. Build Docker Image

```bash
# Build image (the Kellnr token is passed as a BuildKit secret)
export CARGO_REGISTRIES_KELLNR_TOKEN=...   # or cargo login --registry kellnr
docker build \
  --secret id=cargo_token,env=CARGO_REGISTRIES_KELLNR_TOKEN \
  -t photo-archive:latest .

# Tag for registry
docker tag photo-archive:latest ghcr.io/enchantednatures/photo-archive:v1.0.0

# Push to registry
docker push ghcr.io/enchantednatures/photo-archive:v1.0.0
```

### 2. Test with Kind Development Environment

```bash
# Start development environment
make local-up

# Verify health
curl http://localhost:8080/health/live
curl http://localhost:8080/health/ready

# Test API

curl -X POST http://localhost:8080/api/upload \
  -H "Content-Type: application/json" \
  -d '{"key":"test.txt","data":"aGVsbG8="}'


# View logs
make dev-logs
```

### 3. Run Integration Tests

```bash
# Start development environment
make local-up

# Run tests
cargo test -- --ignored --nocapture
```

---

## Manual Kubernetes Deployment

### Create Namespace

```bash
kubectl create namespace photo-archive
```

### Create Secrets

```bash
# Redis connection
kubectl create secret generic photo-archive-secrets \
  --from-literal=redis-url='redis://redis:6379' \
  -n photo-archive


# S3 credentials
kubectl create secret generic photo-archive-s3 \
  --from-literal=aws-access-key-id='your-access-key' \
  --from-literal=aws-secret-access-key='your-secret-key' \
  -n photo-archive

```

### Deploy Base Service

```bash
# Apply the base HelmRelease. Flux builds deploy/chart and resolves the ksvc
# OCI dependency from Chart.lock at reconcile time.
kubectl apply -k deploy/base -n photo-archive


# Get service URL
kubectl get ksvc photo-archive -n photo-archive

# Test
export URL=$(kubectl get ksvc photo-archive -n photo-archive -o jsonpath='{.status.url}')
curl https://$URL/health/live

```


---

## FluxCD GitOps Deployment

GitOps manages infrastructure state via Git. FluxCD syncs manifests to the cluster.

### Repository Structure

```
your-repo/
├── clusters/
│   └── production/
│       ├── flux-system/
│       │   ├── gotk-components.yaml
│       │   └── kustomization.yaml
│       └── photo-archive/
│           ├── kustomization.yaml
│           └── apps.yaml
├── deploy/
│   ├── base/
│   ├── overlays/
│   └── flux/
│       ├── git-repository.yaml
│       ├── kustomization.yaml
│       └── image-repository.yaml
```

### One-command deploy (`make deploy`)

After generating and pushing the repository:

```bash
# Private repositories: create the flux-system SSH deploy-key Secret once
make git-auth

# Commit the working tree, push, and (re)apply the Flux bootstrap for an env
make deploy dev
```

`make deploy <env>` (env: dev, staging, prod) commits any pending changes, pushes, then applies the GitRepository + Kustomizations for that environment — the apply is a no-op after the first run, so day-to-day it is "commit + push + reconcile". Flux then reconciles `deploy/overlays/<env>`.

Generation knobs that shape this flow:

| Prompt | Effect |
|---|---|
| `git_auth_secret` | GitRepository pulls over SSH with a `secretRef`; empty keeps public HTTPS |
| `image_pull_secret` | Adds `imagePullSecrets` to the app image; create the encrypted Secret from `deploy/overlays/dev/image-pull-secret.sops.yaml.example` |
| `custom_domain` | Adds a `ClusterDomainClaim` + `DomainMapping` (dev overlay) for the given hostname |
| `network_policy_allow_all` | Adds an allow-all NetworkPolicy to the dev namespace |
| `target_namespace` | Namespace for every overlay (each renders a Namespace object when it is not `default`) |
| `postgres_storage_class` | Sets `spec.storage.storageClass` on the CNPG `Cluster` (default `standard`) |
| `postgres_instances_{dev,staging,prod}` | Replica count per environment (1/2/3) |
| `postgres_pooler` | Adds the PgBouncer `Pooler` and routes the app through `APP__POSTGRES__HOST` |

The Kubeconfig used by `make bootstrap`/`make deploy` is `$KUBECONFIG` when set, otherwise `CLUSTER_KUBECONFIG` (defaults to `~/.kube/config`). The local Kind cluster is `make local-up` / `make local-down`; SOPS configuration starts from the gitignored `.sops.yaml` (copy `.sops.yaml.example`); no Secret is SOPS-encrypted in the generated tree.

### Step 1: Create GitRepository

```bash
# Create GitRepository source
kubectl apply -f deploy/flux/git-repository.yaml -n photo-archive
```

`deploy/flux/git-repository.yaml`:
```yaml
apiVersion: source.toolkit.fluxcd.io/v1beta2
kind: GitRepository
metadata:
  name: photo-archive
  namespace: photo-archive
spec:
  interval: 1m
  url: https://github.com/enchantednatures/photo-archive
  ref:
    branch: main
  secretRef:
    name: github-token
```

### Step 2: Create Kustomization

```bash
# Bootstrap Flux to track this repo + deploy to production
make bootstrap production
```

Or apply manually per environment:

```bash
kubectl apply -f deploy/flux/kustomization-prod.yaml
```

`deploy/flux/kustomization-prod.yaml`:
```yaml
apiVersion: kustomize.toolkit.fluxcd.io/v1beta2
kind: Kustomization
metadata:
  name: photo-archive
  namespace: photo-archive
spec:
  interval: 5m
  sourceRef:
    kind: GitRepository
    name: photo-archive
  path: ./deploy/overlays/prod
  prune: true
  timeout: 2m
```

### Step 3: Enable Image Automation

Automatically update image references when new images are pushed:

```yaml
# deploy/flux/image-repository.yaml
apiVersion: image.toolkit.fluxcd.io/v1beta2
kind: ImageRepository
metadata:
  name: photo-archive
  namespace: photo-archive
spec:
   image: ghcr.io/enchantednatures/photo-archive
  interval: 5m
  secretRef:
    name: registry-credentials

# deploy/flux/image-policy.yaml
apiVersion: image.toolkit.fluxcd.io/v1beta2
kind: ImagePolicy
metadata:
  name: photo-archive
  namespace: photo-archive
spec:
  imageRepositoryRef:
    name: photo-archive
  policy:
    semver:
      range: ">=1.0.0"

# Alternative: Use the 'release' tag for stable deployments
# This tag is automatically applied by the release workflow
# deploy/flux/image-policy-release.yaml
apiVersion: image.toolkit.fluxcd.io/v1beta2
kind: ImagePolicy
metadata:
  name: photo-archive-release
  namespace: photo-archive
spec:
  imageRepositoryRef:
    name: photo-archive
  filterTags:
    pattern: '^release$'
  policy:
    alphabetical:
      order: asc
```

**Image Policy Options:**

1. **SHA-based (Continuous Deployment)**: Automatically deploy every commit to main
   - Pattern: `sha-[a-f0-9]{7}`
   - Use case: Dev/staging environments
   - Pros: Immediate feedback, automated
   - Cons: May deploy broken builds

2. **Release tag (Stable Deployment)**: Deploy only when you create a release
   - Pattern: `release`
   - Use case: Production environments
   - Pros: Controlled, stable, tested
   - Cons: Manual release process

3. **SemVer (Version-based)**: Deploy specific semantic versions
   - Pattern: Semver range (e.g., `>=1.0.0`)
   - Use case: Production with version control
   - Pros: Explicit versioning, rollback-friendly
   - Cons: Requires version management

### Step 4: Apply Deployment

```bash
# Create FluxCD resources
kubectl apply -k deploy/flux

# Sync FluxCD
flux reconcile source git flux-system

# Verify sync
flux get kustomizations --watch
```

---


## Post-Deploy Verification (Cluster Smoke)

The local Kind suite (`make local-up`, `make dev-test`) proves the manifests render and the service works against the fakes it ships with. It cannot prove the parts that only exist on a real cluster: ObjectBucketClaim binding to Ceph RGW, registry pulls with real credentials, DNS/cert issuance for `DomainMapping`, admission policies, or image automation committing tags back to git.

`feature_cluster_smoke` generates `.github/workflows/smoke-deploy.yaml`, which closes that gap **without ever deploying**:

- Trigger: `workflow_run` of `CI/CD Pipeline` on `main` (post-merge) and manual `workflow_dispatch`. It is never triggered by `pull_request`, so fork code cannot reach the cluster.
- Flux stays the only deployer. The job reconciles the `photo-archive-<env>` Kustomization, waits for the `HelmRelease` and Knative Service, then asserts the running image digest equals the digest of the `sha-<commit>` tag CI just pushed.
- Endpoint checks run against the live URL: `/health/live`, `/health/ready`, `/metrics`, `/api/v1/hello`, plus a Postgres upsert/read-back and an S3 write/read/delete when those features are enabled.

- Bucket notifications: the S3 check writes an object, then the job polls `/metrics` for `bucket_notifications_received_total`. The cluster must have Rook Ceph (`CephObjectStore` + bucket StorageClass) and the `redpanda` operator installed.

- Without `SMOKE_KUBECONFIG_B64` the job is a no-op (green), so enabling the prompt before wiring a cluster breaks nothing.

The workflow targets the `dev` GitHub environment (and the matching overlay). Protect that environment with required reviewers if the cluster is shared. When image updates are disabled, the commit-digest assertion degrades to a warning, because the deployed tag is only bumped by `make deploy`.

### Credentials and RBAC

Create a ServiceAccount with the minimum permissions and store its kubeconfig base64-encoded:

```bash
kubectl -n flux-system create serviceaccount ci-smoke

# flux-system: read + request a reconcile (patching the requestedAt
# annotation only; desired state still comes from git)
kubectl -n flux-system create role ci-smoke-flux --verb=get,list,watch,patch --resource=kustomizations.kustomize.toolkit.fluxcd.io
kubectl -n flux-system create role ci-smoke-flux-sources --verb=get,list,watch --resource=gitrepositories.source.toolkit.fluxcd.io
kubectl -n flux-system create role ci-smoke-flux-images --verb=get,list,watch,patch --resource=imageupdateautomations.image.toolkit.fluxcd.io
kubectl -n flux-system create rolebinding ci-smoke-flux \
  --role=ci-smoke-flux --serviceaccount=flux-system:ci-smoke
kubectl -n flux-system create rolebinding ci-smoke-flux-sources \
  --role=ci-smoke-flux-sources --serviceaccount=flux-system:ci-smoke
kubectl -n flux-system create rolebinding ci-smoke-flux-images \
  --role=ci-smoke-flux-images --serviceaccount=flux-system:ci-smoke

# app namespace: read the HelmRelease and the workload
kubectl -n photo create role ci-smoke-app --verb=get,list,watch \
  --resource=helmreleases.helm.toolkit.fluxcd.io,services.serving.knative.dev
kubectl -n photo create rolebinding ci-smoke-app \
  --role=ci-smoke-app --serviceaccount=flux-system:ci-smoke


# Token-based kubeconfig for CI
kubectl -n flux-system create token ci-smoke --duration=8760h
```

Build the kubeconfig from that token and the cluster's server/CA, then store it:

```bash
KUBECONFIG_RAW=$(base64 -w0 < ci-smoke.kubeconfig)
gh secret set SMOKE_KUBECONFIG_B64 --body "$KUBECONFIG_RAW"
```


If the Knative `status.url` is not resolvable from the runner, set the public URL as a repository variable:


```bash
gh variable set SMOKE_SERVICE_URL --body "https://photo-archive.example.com"
```

### Running it

```bash
# After a merge it runs automatically; to verify on demand:
gh workflow run "Cluster Smoke" -f expected_sha="$(git rev-parse HEAD)"
```

`SMOKE_KUBECONFIG_B64` is the only required secret. Add registry credentials to the "Log in to the registry" step if you push to a private non-GHCR registry; otherwise the workflow warns and skips the digest assertion while still checking the endpoints.

To disable the workflow, remove `.github/workflows/smoke-deploy.yaml` (or generate without `feature_cluster_smoke`).

---


## Environment-Specific Deployment



### Development

```bash
# Deploy to development namespace
kubectl apply -k deploy/overlays/dev -n photo-archive-dev

# Configuration:
# - Min 1 replica (no scale-to-zero)
# - Debug logging
# - RustFS for storage
# - Lower resource limits
```

`deploy/overlays/dev/kustomization.yaml`:
```yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
namespace: photo-archive-dev
resources:
  - ../../base

patchesStrategicMerge:
- |-
  apiVersion: serving.knative.dev/v1
  kind: Service
  metadata:
    name: photo-archive
  spec:
    template:
      metadata:
        annotations:
          autoscaling.knative.dev/minScale: "1"
          autoscaling.knative.dev/maxScale: "10"
          autoscaling.knative.dev/target: "10"
      spec:
        containerConcurrency: 10
```

### Staging

```bash
# Deploy to staging namespace
kubectl apply -k deploy/overlays/staging -n photo-archive-staging

# Configuration:
# - 2-20 replicas
# - Info logging
# - AWS S3 storage
# - Higher resource limits
```

`deploy/overlays/staging/kustomization.yaml`:
```yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
namespace: photo-archive-staging
resources:
  - ../../base

patches:
- patch: |-
    apiVersion: serving.knative.dev/v1
    kind: Service
    metadata:
      name: photo-archive
    spec:
      template:
        metadata:
          annotations:
            autoscaling.knative.dev/minScale: "2"
            autoscaling.knative.dev/maxScale: "20"
            autoscaling.knative.dev/targetUtilizationPercentage: "70"
        spec:
          template:
            spec:
              containers:
              - name: user-container
                env:
                - name: APP__TELEMETRY__LOG_LEVEL
                  value: "info"
                - name: APP_ENV
                  value: "staging"
  target:
    kind: Service
    name: photo-archive
```

### Production

```bash
# Deploy to production namespace
kubectl apply -k deploy/overlays/prod -n photo-archive-prod

# Configuration:
# - 5-100 replicas
# - Warn logging
# - AWS S3 with high availability
# - Production secrets via External Secrets
```

`deploy/overlays/prod/kustomization.yaml`:
```yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
namespace: photo-archive-prod
resources:
  - ../../base

patches:
- patch: |-
    apiVersion: serving.knative.dev/v1
    kind: Service
    metadata:
      name: photo-archive
    spec:
      template:
        metadata:
          annotations:
            autoscaling.knative.dev/minScale: "5"
            autoscaling.knative.dev/maxScale: "100"
            autoscaling.knative.dev/targetUtilizationPercentage: "80"
        spec:
          template:
            spec:
              containers:
              - name: user-container
                env:
                - name: APP__TELEMETRY__LOG_LEVEL
                  value: "warn"
                - name: APP_ENV
                  value: "production"
                resources:
                  limits:
                    memory: "1Gi"
                    cpu: "1000m"
                  requests:
                    memory: "512Mi"
                    cpu: "500m"
  target:
    kind: Service
    name: photo-archive

secretGenerator:
- name: photo-archive-secrets
  envs:
  - .env.production
```

---

## Rollback Procedures


### Option 1: Manual Revision Rollback

```bash
# List revisions
kubectl revisions list -n photo-archive

# Rollback to previous revision
kubectl rollout undo service/photo-archive -n photo-archive

# Rollback to specific revision
kubectl set traffic photo-archive \
  --revision=photo-archive-00001 \
  --percent=100 \
  -n photo-archive
```


### Option 2: Git Rollback (GitOps)

```bash
# Revert commit
git revert <commit-hash>

# Push to trigger FluxCD sync
git push origin main

# Verify new revision deployed
flux get kustomizations -n photo-archive
```


### Option 3: Canary Rollback

If using canary deployment:

```bash
# Shift all traffic back to stable
kubectl set traffic photo-archive \
  --revision=photo-archive-stable \
  --percent=100 \
  -n photo-archive
```


---


## Traffic Splitting

Knative supports traffic splitting between revisions for canary deployments.

### Example: 10% Traffic to New Version

```bash
# Deploy new version
kubectl set image service/photo-archive \
  user-container=ghcr.io/enchantednatures/photo-archive:v2.0.0 \
  -n photo-archive

# Split traffic: 90% v1, 10% v2
kubectl set traffic photo-archive \
  --revision=photo-archive-00001=90 \
  --revision=photo-archive-00002=10 \
  -n photo-archive

# Monitor traffic split
kubectl describe ksvc photo-archive -n photo-archive
```

### Gradual Rollout

```bash
# 10%
kubectl set traffic photo-archive \
  --revision=photo-archive-00001=90 \
  --revision=photo-archive-00002=10

# Wait and monitor (e.g., check error rates in Prometheus)
# Then increase to 25%
kubectl set traffic photo-archive \
  --revision=photo-archive-00001=75 \
  --revision=photo-archive-00002=25

# 50%
kubectl set traffic photo-archive \
  --revision=photo-archive-00001=50 \
  --revision=photo-archive-00002=50

# 100% to new version
kubectl set traffic photo-archive \
  --revision=photo-archive-00002=100
```

### Blue-Green Deployment

```bash
# Create blue (current) revision
kubectl set traffic photo-archive \
  --revision=photo-archive-00001=100

# Deploy green (new) revision
kubectl apply -f deploy/overlays/prod -n photo-archive

# Shift all traffic to green
kubectl set traffic photo-archive \
  --revision=photo-archive-00002=100

# Keep blue for rollback
# Delete blue later after verification
```



---

## Monitoring Deployments

### Check Service Status

```bash

# Get service URL
kubectl get ksvc photo-archive -n photo-archive

# Get service details
kubectl describe ksvc photo-archive -n photo-archive

# Get pods
kubectl get pods -n photo-archive -l serving.knative.dev/service=photo-archive

# Get revisions
kubectl revisions list -n photo-archive

```

### Check FluxCD Status

```bash
# Get FluxCD sources
flux get sources git -n photo-archive

# Get FluxCD kustomizations
flux get kustomizations -n photo-archive

# Sync manually
flux reconcile kustomization photo-archive -n photo-archive

# Get conditions
flux get kustomizations -n photo-archive --watch
```

### View Logs

```bash
# Service logs
kubectl logs -f -n photo-archive deployment/photo-archive

# Specific pod
kubectl logs -f -n photo-archive <pod-name>

# Previous revision logs
kubectl logs -f -n photo-archive deployment/photo-archive --previous


# Knative serving logs
kubectl logs -n knative-serving deployment/controller
kubectl logs -n knative-serving deployment/autoscaler

```

---

## CI/CD Pipeline

### Continuous Integration (CI)

The CI workflow runs on every push to main and on pull requests:

```yaml
# .github/workflows/ci.yaml
name: CI/CD Pipeline

on:
  push:
    branches: [main]
  pull_request:
    branches: [main]

jobs:
  lint:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v7
      - name: Install Rust
        uses: dtolnay/rust-toolchain@stable
      - name: Run Clippy
        run: cargo clippy --all-targets -- -D warnings
  
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v7
      - name: Run tests
        run: cargo test --all-features
  
  build:
    needs: [lint, test]
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v7
      - name: Build and push Docker image
        uses: docker/build-push-action@v7
        with:
          push: true
          tags: |
            ${{ env.REGISTRY }}/${{ github.repository }}:sha-${{ github.sha }}
            ${{ env.REGISTRY }}/${{ github.repository }}:latest
```

### Release Workflow

The release workflow is triggered when you push a Git tag (e.g., `v1.0.0`):

```yaml
# .github/workflows/release.yaml
name: Release

on:
  push:
    tags:
      - 'v*'

jobs:
  create-release:
    runs-on: ubuntu-latest
    steps:
      - name: Create GitHub Release
        uses: softprops/action-gh-release@v2
        with:
          tag_name: ${{ github.ref }}
          name: Release ${{ github.ref }}
  
  build-release:
    needs: create-release
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v7
      - name: Build and push release image
        uses: docker/build-push-action@v7
        with:
          push: true
          tags: |
            ${{ env.REGISTRY }}/${{ github.repository }}:${{ github.ref_name }}
            ${{ env.REGISTRY }}/${{ github.repository }}:release
          build-args: |
            RUST_BASE_IMAGE_TAG=release
```

**Creating a Release:**

```bash
# Tag your commit
git tag -a v1.0.0 -m "Release version 1.0.0"

# Push the tag to trigger the release workflow
git push origin v1.0.0

# The release workflow will:
# 1. Create a GitHub release
# 2. Build a Docker image with Rust 'release' base image if available
# 3. Tag the image with version (1.0.0) and 'release'
# 4. Run security scans
```

**Base Image Policy:**

The release workflow uses a policy-driven approach for selecting Rust base images:

- **Development builds**: Use versioned Rust image (e.g., `rust:1.94-slim`)
- **Release builds**: Prefer `rust:release` tag if available, otherwise fall back to versioned tag
- **Benefits**: 
  - Stable, tested Rust versions for releases
  - Reproducible builds across environments
  - Security patches applied to release images

### FluxCD Integration

Once images are pushed, FluxCD can automatically deploy them based on your ImagePolicy:

```bash
# Deploy using the 'release' tag (recommended for production)
kubectl apply -f - <<EOF
apiVersion: image.toolkit.fluxcd.io/v1beta2
kind: ImagePolicy
metadata:
  name: photo-archive-release
  namespace: flux-system
spec:
  imageRepositoryRef:
    name: photo-archive
  filterTags:
    pattern: '^release$'
EOF

# Deploy using semver (alternative for version-controlled deployments)
kubectl apply -f - <<EOF
apiVersion: image.toolkit.fluxcd.io/v1beta2
kind: ImagePolicy
metadata:
  name: photo-archive-semver
  namespace: flux-system
spec:
  imageRepositoryRef:
    name: photo-archive
  policy:
    semver:
      range: ">=1.0.0"
EOF
```

---

## Troubleshooting Deployments


### Service Not Ready

```bash
# Describe service
kubectl describe ksvc photo-archive -n photo-archive

# Check conditions
kubectl get ksvc photo-archive -n photo-archive -o jsonpath='{.status.conditions[*]}' | jq
```


Common issues:
- **ImagePullBackOff**: check image registry credentials.
- **CrashLoopBackOff**: check application logs.
- **ConfigMissing**: check ConfigMaps and Secrets exist.

### Pods Not Starting

```bash
# Check pod status
kubectl get pods -n photo-archive

# Get pod events
kubectl describe pod <pod-name> -n photo-archive

# Check pod logs
kubectl logs <pod-name> -n photo-archive

# Common issues:
# - OOMKilled: Increase memory limits
# - FailedScheduling: Check node resources
# - ContainerCreating: Check image pull progress
```

### FluxCD Not Syncing

```bash
# Get FluxCD logs
kubectl logs -n flux-system deployment/source-controller
kubectl logs -n flux-system deployment/kustomize-controller

# Check GitRepository status
kubectl get gitrepository -n photo-archive

# Check Kustomization status
kubectl get kustomization -n photo-archive

# Reconcile manually
flux reconcile source git flux-system
flux reconcile kustomization photo-archive -n photo-archive
```

---

## Security Best Practices

1. **Use Secrets for Credentials**:
   ```yaml
   env:
   - name: AWS_ACCESS_KEY_ID
     valueFrom:
       secretKeyRef:
         name: photo-archive-secrets
         key: aws-access-key-id
   ```

2. **Enable RBAC**:
   ```yaml
   apiVersion: v1
   kind: ServiceAccount
   metadata:
     name: photo-archive
   ---
   apiVersion: rbac.authorization.k8s.io/v1
   kind: Role
   rules:
   - apiGroups: [""]
     resources: ["configmaps", "secrets"]
     verbs: ["get", "list"]
   ```

3. **Network Policies**:
   ```yaml
   apiVersion: networking.k8s.io/v1
   kind: NetworkPolicy
   metadata:
     name: photo-archive
   spec:
     podSelector:
       matchLabels:
         serving.knative.dev/service: photo-archive
     policyTypes:
     - Ingress
     - Egress
   ```

4. **Image Vulnerability Scanning**:
   ```yaml
   - name: Run Trivy
     run: trivy image --severity HIGH,CRITICAL ${{ secrets.REGISTRY }}/photo-archive:${{ github.sha }}
   ```

See `docs/SECURITY.md` for complete security guidance.

---

## Next Steps

- **Configuration**: See `docs/CONFIGURATION.md` for environment-specific config
- **Monitoring**: See `docs/MONITORING.md` for observability
- **Troubleshooting**: See `docs/TROUBLESHOOTING.md` for deployment issues
- **Security**: See `docs/SECURITY.md` for hardening
