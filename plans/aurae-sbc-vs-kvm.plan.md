# Aurae OS SBC (Raspberry Pi 4) vs KVM VM — Immutable Image Plan

## Overview

Extend the KVM immutable OS plan (`plans/aurae-kvm-os.plan.md`) to cover a Raspberry Pi 4 (ARM64) SBC target. This plan documents architectural differences, required changes, and an implementation roadmap for providing aurae-os images for both KVM cloud VMs and SBCs from a shared codebase.

**Goal**: One `auraed` binary, one rootfs build recipe, two boot chains — adapted to each platform's constraints.

## Key Differences: SBC vs KVM

### 1. Architecture & Binary

| Aspect | KVM VM | RPi 4 SBC |
|--------|--------|-----------|
| **CPU** | x86_64 (host CPU passthrough) | ARM64 (Cortex-A72, BCM2711) |
| **Guest kernel** | `linux-config-x86_64` (CH fork 6.1.6) | New `linux-config-arm64` needed |
| **auraed target** | `x86_64-unknown-linux-musl` | `aarch64-unknown-linux-musl` (already in musl target set) |
| **Static binary** | Single binary — no libc needed | Same, but musl on aarch64 may need different sysroot |
| **eBPF probes** | x86_64 BPF bytecode (`bpfel-unknown-none`) | ARM64 BPF bytecode — same `bpfel` format (BPF is arch-neutral at bytecode level, but JIT must target ARM64) |
| **Crypto** | x86 AES-NI, SHA-NI hardware accel | ARM64 NEON/crypto extensions (kernel handles, but kernel config differs) |

**Implication**: Cargo cross-build is straightforward (musl + rustup targets). The `Makefile` already uses `$(uname_m)` for target selection. The real work is the ARM64 guest kernel and boot chain.

### 2. Boot Chain

| Aspect | KVM VM | RPi 4 SBC |
|--------|--------|-----------|
| **Bootloader** | None (direct kernel boot via QEMU `-kernel`) | U-Boot or Raspberry Pi firmware (`bootcode.bin`) required |
| **Kernel boot method** | `qemu -kernel bzImage -append "root=/dev/vda ro rootfstype=squashfs"` | U-Boot: `load mmc 0 $kernel_addr kernel.img` → `bootm` (or `booti` for zImage/kernel) |
| **Device tree** | Not required (QEMU provides DTB or kernel auto-detects) | **Required** — `bcm2837-rpi-3-b+.dtb` or `bcm2837-rpi-4-b.dtb` |
| **Root device** | `/dev/vda` (virtio-blk) | `/dev/mmcblk0` (SD card / eMMC) |
| **Firmware** | None (KVM hypervisor provides virtual hardware) | Raspberry Pi non-free firmware blobs (`*.dat`, `*.elf`) may be required for GPU, V3D, WiFi/BT |
| **Initramfs** | None (squashfs direct boot) | Potentially needed if SD card drivers need firmware loaded first |

**Implication**: The KVM plan's "no bootloader, no initramfs" approach works for KVM. On RPi, we need either:
- Option A: **U-Boot** as bootloader (modern, Linux-native, handles squashfs, DTB, environment)
- Option B: **Raspberry Pi firmware** (proprietary, but proven) with a `cmdline.txt` boot args file

Recommend **U-Boot** for a fully open-source stack. U-Boot supports squashfs directly via `CONFIG_SQUASHFS=y`.

### 3. Guest Kernel Configuration

| Feature | x86_64 KVM config (already present) | ARM64 SBC config (needs adding) |
|---------|-------------------------------------|----------------------------------|
| Architecture | `CONFIG_X86_64=y` | `CONFIG_ARM64=y`, `CONFIG_ARCH_BCM2835=y`, `CONFIG_ARCH_BCM2836=y` |
| VirtIO storage | `CONFIG_VIRTIO_BLK=y`, `CONFIG_VIRTIO=y` | `CONFIG_MMC=y`, `CONFIG_MMC_BCM2835=y` (SD card driver) |
| VirtIO network | `CONFIG_VIRTIO_NET=y`, `CONFIG_VIRTIO_PCI=y` | `CONFIG_USB_NET_DRIVERS=y`, `CONFIG_USBNET` (USB-Ethernet on Pi 4) or `CONFIG_BCMGENET=y` (built-in Ethernet) |
| Squashfs | **Missing** (needs adding per KVM plan) | `CONFIG_SQUASHFS=y`, `CONFIG_SQUASHFS_ZSTD=y` |
| Overlay | `CONFIG_OVERLAY_FS=y` | Same |
| Tmpfs | `CONFIG_TMPFS=y` | Same |
| Devtmpfs | `CONFIG_DEVTMPFS_MOUNT=y` | Same |
| Device tree | Not needed | **Required** — `CONFIG_OF=y`, `CONFIG_OF_FLAT_TREE=y` or `CONFIG_OF_EMBEDDED` |
| MMC/SD | Not present | **Required** — `CONFIG_MMC=y`, `CONFIG_MMC_BCM2835=y` |
| Genet (Ethernet) | Not present | **Required** — `CONFIG_BCMGENET=y` |
| BCM2835 watchdog | Not present | Recommended for crash recovery: `CONFIG_BCM2835_WDT=y` |
| PMIC/Power | `CONFIG_ACPI=y` | `CONFIG_POWER_RESET_BCM2835=y` (or equivalent) |
| GPIO | Not present | Optional but useful: `CONFIG_GPIO_BCM2835=y` |
| RTC | Not present | `CONFIG_RTC_DRV_BCM2835=y` |
| USB OTG | Not present | `CONFIG_USB_DWC2` (Pi 4 USB-C data) |
| CPU Idle | `CONFIG_CPU_IDLE=y`, `CONFIG_ARM64_CPUIDLE` | ARM-specific idle drivers |
| HZ | `CONFIG_HZ_250=y` | ARM64 default `CONFIG_HZ_250=y` or `CONFIG_HZ_1000=y` |
| KVM guest | `CONFIG_KVM_GUEST=y`, `CONFIG_PVH=y` | Not needed (bare metal SBC) |
| ACPI | `CONFIG_ACPI=y` | Not needed (uses DTB instead) |

**Implication**: The ARM64 kernel config is a new file. The base can start from `make defconfig` for a BCM2835/BCM2711 platform (Raspberry Pi 4), then prune aggressively to match the "minimal immutable" philosophy. Key difference: **no ACPI, no KVM guest, no virtio** — instead MMC, Genet, device tree.

### 4. Image Layout & Boot Partition

| Aspect | KVM VM | RPi 4 SBC |
|--------|--------|-----------|
| **Disk format** | Raw file, no partition table | Two partitions: FAT32 boot partition (256MB) + squashfs rootfs |
| **Boot partition contents** | N/A | `kernel8.img` (or `Image`), `bcm2837-rpi-4-b.dtb`, `cmdline.txt`, `config.txt` |
| **Root partition** | Single squashfs (entire disk) | Second partition: squashfs as root |
| **Squashfs path** | Mounted directly as `/dev/vda` | Mounted as `/dev/mmcblk0p2` |
| **Boot args** | QEMU `-append "root=/dev/vda ro rootfstype=squashfs ..."` | `cmdline.txt`: `root=/dev/mmcblk0p2 ro rootfstype=squashfs rootwait ...` |

### 5. Power Management

| Aspect | KVM VM | RPi 4 SBC |
|--------|--------|-----------|
| **Power control** | QMP (`system_powerdown`) + ACPI `reboot(2)` syscall | `reboot(2)` syscall (same API) — BCM2835 power-off via sysfs or direct register access |
| **ACPI** | Present in x86 config | Not present on BCM2711; power-off handled by SoC-specific driver |
| **Hardware watchdog** | Not present (VM can be monitored externally) | **Strongly recommended** — `CONFIG_BCM2835_WDT=y` for crash recovery (SBC runs headless) |
| **Thermal** | KVM host handles cooling | SoC throttling at 80°C+; may need user-space monitoring (optional in aURAE) |

### 6. Network

| Aspect | KVM VM | RPi 4 SBC |
|--------|--------|-----------|
| **Interface name** | `eth0` (virtio-net) | `eth0` (BCM Genet controller) — same name |
| **Current config** | Static IPv6 `fe80::2/64` on `eth0` | Same static config works |
| **DHCP** | Not currently supported | Might be needed for production; DHCP client is not in our rootfs (no shell, no coreutils) |
| **Network driver** | `virtio_net` (kernel handles) | `bcmgenet` (kernel handles) — same rtnetlink API |
| **WiFi/BT** | Not present | Pi 4 has RTL8153 USB-Ethernet + BCM4345c5 WiFi/BT — but for immutable headless node, skip WiFi |

**Implication**: The `Network` module's `rtnetlink` approach works identically on both platforms. No code changes needed for network config. Adding DHCP would require including a DHCP client binary (udhcpc, etc.) in the rootfs — out of scope for immutable design.

### 7. Resource Constraints

| Aspect | KVM VM | RPi 4 SBC |
|--------|--------|-----------|
| **RAM** | 1-4GB typical, unlimited from host | Pi 4: 2/4/8GB — **2GB models are tight** for immutable OS with overlays |
| **Storage** | Virtio-blk SSD (fast) | MicroSD card (slow, wear-limited) or USB-C SSD |
| **CPU** | Host cores, unlimited | 4x Cortex-A72 @ 1.5GHz (modest) |
| **Image size target** | <100MB squashfs | <100MB squashfs (same) — but overlay space in RAM is tighter on 2GB model |
| **Mutable overlay cost** | tmpfs in RAM — cheap | tmpfs in RAM — counts against limited RAM budget. On 2GB Pi, `/var` overlay with logs + certs could be 100-200MB |

### 8. Security & Immutability Differences

| Aspect | KVM VM | RPi 4 SBC |
|--------|--------|-----------|
| **Physical access** | Remote only | Physical access to SBC = serial console access = init bypass |
| **Secure boot** | Not relevant (cloud) | Pi 4 supports UEFI Secure Boot (limited), or bootrom chain with custom U-Boot |
| **Rootfs integrity** | `readonly=on` drive + squashfs | `readonly=on` mount + squashfs — but physical access bypasses this |
| **Attestation** | Can measure disk image hash via host | No equivalent; measurement requires TPM or remote attestation hook |

## Implementation Plan

### Step 1 — ARM64 Guest Kernel Configuration

**File**: `hypervisor/guest-kernel/linux-config-arm64` (new)

Start from `make defconfig` for aarch64, then selectively enable:
- `CONFIG_ARM64=y`, `CONFIG_ARCH_BCM2835=y`, `CONFIG_ARCH_BCM2836=y` (BCM2711 in Pi 4)
- `CONFIG_MMC=y`, `CONFIG_MMC_BCM2835=y` (SD card/eMMC)
- `CONFIG_BCMGENET=y` (built-in Ethernet)
- `CONFIG_SQUASHFS=y`, `CONFIG_SQUASHFS_ZSTD=y`
- `CONFIG_OVERLAY_FS=y`, `CONFIG_TMPFS=y`, `CONFIG_DEVTMPFS_MOUNT=y`
- `CONFIG_OF=y` (device tree)
- `CONFIG_BCM2835_WDT=y` (hardware watchdog)
- `CONFIG_BINFMT_ELF=y`, `CONFIG_ARMV8_DEPRECATED`, `CONFIG_ARM64_ERRATUM_*` (all needed for BCM2711)
- Prune: no ACPI, no KVM guest, no x86 crypto accel, no PCI (BCM2711 uses AMBA/AXI bus)

Kernel version: use the same CH fork (6.1.6) for consistency, or consider a newer LTS (6.6/6.12) — **decision needed**.

### Step 2 — U-Boot as SBC Bootloader

**File**: `hypervisor/guest-kernel/u-boot-rpi4.conf` (new) or build recipe in `images/sbc/`

U-Boot build for Raspberry Pi 4:
```bash
make rpi_4_defconfig
make ARCH=arm64 CROSS_COMPILE=aarch64-linux-gnu-
```

Key U-Boot config changes:
- `CONFIG_SQUASHFS=y` — to read squashfs directly from SD card
- `CONFIG_ARMV8_CRYPTO=y` — ARM64 crypto accel
- Environment: set default boot command to load kernel + DTB from FAT32 partition, mount squashfs from second partition as root

U-Boot serves as the "initramfs equivalent" — nothing else needed before kernel.

### Step 3 — SBC Image Recipe: `images/sbc/mkrootfs-sbc.sh`

**File**: `images/sbc/mkrootfs-sbc.sh` (new)

Creates a two-partition disk image:
1. **FAT32 boot partition** (256MB):
   - `kernel8.img` (from ARM64 kernel build, Image format with appended DTB)
   - `bcm2837-rpi-4-b.dtb` (device tree blob)
   - `cmdline.txt`: `root=/dev/mmcblk0p2 ro rootfstype=squashfs rootwait console=ttyS0,115200`
   - `config.txt`: minimal config (disable GPU, set serial console, set dtmblob)
2. **Squashfs root partition**: Same recipe as KVM plan Step 2, but:
   - `auraed` binary from `target/aarch64-unknown-linux-musl/release/auraed`
   - Same PKI, eBPF, overlay setup
   - `root=/dev/mmcblk0p2` boot args (not `/dev/vda`)

### Step 4 — Makefile Targets for SBC

Add to `Makefile`:

```make
.PHONY: sbc-image
sbc-image: musl pki-check ebpf ## Build immutable SBC (Raspberry Pi 4) disk image
	./images/sbc/mkrootfs-sbc.sh $(os_dir)

.PHONY: sbc-prepare
sbc-prepare: ## Build ARM64 guest kernel + U-Boot for SBC
	./images/sbc/prepare.sh $(os_dir)

.PHONY: sbc-write
sbc-write: ## Write SBC image to SD card (requires $SDCARD=/dev/sdX)
	sudo dd if=$(os_dir)/aurae-sbc-$(gitrev).img of=$(SDCARD) bs=4M conv=fsync
```

### Step 5 — auraed Platform Adaptation

**File**: `auraed/src/init/system_runtimes/pid1_system_runtime.rs`

Minimal changes — both platforms share the same `MountSpec` and overlay logic. The only platform-specific difference is:
- **SBC**: no ACPI power handling. The `power.rs` module uses `reboot(2)` syscall which is universal. On ARM64 without ACPI, `reboot(LINUX_REBOOT_CMD_POWEROFF)` may need additional steps — check BCM2835 power-off driver compatibility.
- **SBC**: no virtio-specific device paths. The `Network` module uses rtnetlink by interface name (`eth0`) — same on both platforms.

**Decision**: `pid1_system_runtime.rs` needs **no platform-specific changes** if we use the same interface naming and mount hierarchy. The overlay code from KVM plan Step 5 applies to both.

### Step 6 — Verification Differences

| Check | KVM | SBC (RPi 4) |
|-------|-----|-------------|
| Boot medium | QEMU on any x86_64 host | Physical RPi 4 (or QEMU `virt` machine with SD card emulation) |
| Serial console | `ttyS0` (QEMU UART) | `ttyS0` (Pi 4 debug UART on GPIO 14/15) or `tty0` (HDMI) |
| gRPC access | Host port forwarding (QEMU `-netdev user,hostfwd`) | Same LAN, or USB-C gadget (RNDIS) |
| Rollback test | Deploy broken image → QEMU exits | Deploy broken image → Pi won't boot → swap `current` symlink via second Pi or remove+reinsert SD card |
| Watchdog test | Not applicable | Inject panic → hardware watchdog resets Pi in ~30s |

## Acceptance Criteria

- [x] ARM64 guest kernel config (`hypervisor/guest-kernel/linux-config-arm64`) with BCM2711/SBC-relevant drivers
- [ ] `make sbc-prepare` builds kernel8.img + DTB from ARM64 kernel source
- [ ] U-Boot build for Raspberry Pi 4 with squashfs support
- [x] SBC image recipe (`images/sbc/mkrootfs-sbc.sh`) creates two-partition disk image (FAT32 boot + squashfs root)
- [ ] `make sbc-image` builds the complete SBC disk image
- [x] `make sbc-write` writes image to SD card
- [x] `auraed` PID-1 runtime works on ARM64 with overlay mounts (shared code with KVM)
- [x] Hardware watchdog (`bcm2835_wdt`) configured for crash recovery
- [x] Serial console boot args configured (`console=ttyS0,115200`)
- [x] Architecture comparison documented in `docs/sbc-vs-kvm.md`
- [x] All deliverables live in-repo: `plans/`, `docs/`, `images/sbc/`, `hypervisor/guest-kernel/`, `Makefile`

## Files to Create

| Path | Description |
|------|-------------|
| `hypervisor/guest-kernel/linux-config-arm64` | ARM64 kernel config for BCM2711/SBC |
| `images/sbc/mkrootfs-sbc.sh` | SBC disk image builder (FAT32 + squashfs) |
| `images/sbc/prepare.sh` | ARM64 kernel + U-Boot build script |
| `docs/sbc-vs-kvm.md` | Architecture comparison document |
| `docs/sbc-boot.md` | SBC boot flow diagram + U-Boot + DTB documentation |

## Files to Modify

| Path | Description |
|------|-------------|
| `Makefile` | Add `sbc-prepare`, `sbc-image`, `sbc-write` targets |
| `auraed/src/init/system_runtimes/pid1_system_runtime.rs` | Overlay mount code (shared with KVM plan) |
| `auraed/src/init/fs.rs` | Overlay mount helper (shared with KVM plan) |
| `hypervisor/guest-kernel/Makefile` (if exists) | Add ARM64 kernel build target |

## Notes

### Assumptions

- **U-Boot over Pi firmware**: U-Boot is fully open-source and can read squashfs directly, avoiding proprietary Broadcom blobs. The Pi firmware chain is proven but introduces closed-source components. For a fully open-source stack, U-Boot is preferred.
- **Same kernel version**: Use the CH fork 6.1.6 for both x86_64 and ARM64. If ARM64 support is insufficient in this version, bump to 6.6 LTS — this is the riskiest decision point.
- **No WiFi/BT**: The Pi 4's WiFi/BT chip (BCM4345c5) requires non-free firmware blobs. Since this is a headless immutable node, skip WiFi entirely. USB-Ethernet (RTL8153 on Pi 4) is an alternative but adds complexity.
- **Serial console**: Use GPIO 14/15 UART (ttyS0, 115200 baud) — standard Pi 4 debug console. HDMI console (`tty0`) is optional for local debugging.
- **Overlay memory cost**: On a 2GB Pi 4, `/var` + `/etc` overlays may consume 50-200MB. This is within budget but worth monitoring. On 8GB models, this is negligible.
- **SD card wear**: Squashfs is read-only — zero write amplification on the rootfs. Mutable overlays go to tmpfs (RAM), so SD card wear is limited to the boot partition writes (very infrequent).
- **USB-C SSD boot**: Pi 4 supports NVMe over USB-C. For production, boot from USB SSD instead of SD card. The boot args change from `root=/dev/mmcblk0p2` to `root=/dev/sda2 rootwait` — this is a configuration difference, not a code change.
- **Device tree**: The Pi 4 uses `bcm2837-rpi-4-b.dtb`. This must be compiled alongside the kernel or shipped in the boot partition. U-Boot loads it before the kernel.
- **eBPF JIT on ARM64**: BPF bytecode (`bpfel-unknown-none`) is arch-neutral. The kernel's BPF JIT compiler converts it to native ARM64 machine code at load time. No changes needed to our eBPF build process — same `bpfel` target, different kernel JIT.
- **Cross-compilation on x86**: We can build the ARM64 kernel and U-Boot from an x86_64 host using the appropriate cross-compiler (`aarch64-linux-gnu-gcc`). The `prepare.sh` script would handle this.

### Risks & Unknowns

1. **Kernel version**: CH fork 6.1.6 may lack adequate BCM2711 support. Need to verify MMC driver, Genet Ethernet, and device tree support. Risk: may need to fork/patch a newer kernel (e.g., 6.6 LTS).
2. **U-Boot squashfs support**: U-Boot's squashfs support requires `CONFIG_SQUASHFS=y` and `CONFIG_SQUASHFS_DECOMP_*`. Need to verify zstd decompression works in U-Boot.
3. **Power-off on BCM2711**: The `reboot()` syscall behavior without ACPI is platform-specific. BCM2835 has a power-off driver, but BCM2711 (Pi 4) may need different handling. Test during verification.
4. **Pi 4 USB-C boot**: Requires `config.txt` setting `program_usb_boot_timeout=1` to enable USB boot from SD card (factory mode) or flashing EEPROM for permanent USB boot. Out of scope but worth documenting.
5. **ARM64 musl cross-build**: Rust cross-compilation to `aarch64-unknown-linux-musl` requires a musl sysroot. Already has musl target installed via rustup. May need `aarch64-linux-gnu` sysroot for link dependencies.

### Out of Scope (Future)

- Secure boot / signed images (dm-verity for SBC storage)
- Per-node certificate provisioning via vsock or cloud-init equivalent
- DHCP support (would require embedding udhcpc in rootfs)
- WiFi/BT support (requires non-free firmware blobs)
- Thermal management in auraed
- A/B partition-based updates (instead of symlink-based)
- TPM/remote attestation
- Docker/OCI runtime integration (container runtime on SBC)
