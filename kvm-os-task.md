# Aurae OS KVM Build & Deploy Task

## Context
We need to build a minimal immutable OS image for KVM cloud with aURAE as PID 1.
The image must have a read-only rootfs, ephemeral storage, and rollback capability.
Target repo: /opt/data/home/git/aurae (BrainbugCloud fork).

## Requirements
1. Create an immutable OS image recipe/Makefile target that builds an aURAE-rooted KVM disk image
2. The image must boot KVM/QEMU with:
   - Read-only rootfs (squashfs or similar)
   - Ephemeral overlay for /var, /tmp, /etc mutable dirs
   - Kernel with KVM-Guest support (use existing guest-kernel config as base)
   - aURAE as PID-1 (auraed running from initramfs or direct kernel)
3. Provide KVM launch script with hot-reload/rollback support
4. Document the architecture in a plan doc

## Acceptance Criteria
- [ ] Image build target documented (recipe or Makefile additions)
- [ ] KVM launch script provided with rollback capability
- [ ] Read-only rootfs strategy documented with overlay mount plan
- [ ] aURAE daemon integration as PID-1 described
- [ ] All deliverables saved in the repo under `plans/` or `docs/`

## Notes
- Existing make targets: `build-guest-kernel`, `prepare-image`, `oci-image-build`
- Guest kernel config: `hypervisor/guest-kernel/linux-config-x86_64` (Cloud-Hypervisor tuned)
- vm_image = Ubuntu Focal cloud image (used as base)
- The repo already has `images/Dockerfile.build` for OCI builds
- Use Fable 5 via Claude Code for research + implementation
