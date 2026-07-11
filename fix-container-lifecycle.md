# Task: Fix Container Lifecycle Blockers for CRI Conformance

## Context

The aURAE CRI implementation completed Phases -1, 0, 1, 1b, 2, and 3 (image store + container lifecycle RPCs). The plan file at `plans/cri-conformance-analysis.plan.md` assumed `TenantContainer::create` returns `Internal` errors on all container specs, but this was incorrect.

Actual blocker discovered after running focused tests: **registry.k8s.io and gcr.io are unreachable from the cluster**, so every container-lifecycle spec fails at image pull before ever reaching container creation. PodSandbox lifecycle tests pass (7/7).

## Requirements

1. Update the plan file with actual findings from the test runs
2. Identify why `oci-client` in auraed can't pull images from registry.k8s.io
3. Fix the image pull issue so container lifecycle specs can run
4. Run the full conformance suite again to validate container lifecycle

## Acceptance Criteria

- [ ] Plan file updated with correct root cause analysis
- [ ] Image pull working from aURAE's image store in cluster environment
- [ ] Container lifecycle specs reachable (not failing on image pull)
- [ ] JUnit report updated with container lifecycle results

## Notes

- PodSandbox lifecycle: 7 passed, 2 failed (sysctl tests need containers)
- Image store implemented in `auraed/src/cri/image_store.rs`
- `oci-client` crate used for PullImage
- Cluster egress is restricted but HTTPS/443 works (verified via curl)