# Aurae OS: SBC (Raspberry Pi 4) vs KVM VM

The immutable aurae OS image comes in two flavors built from a shared
codebase: a KVM/QEMU cloud VM image (x86_64) and an SBC image for the
Raspberry Pi 4 (ARM64/BCM2711). One `auraed` binary design, one rootfs
recipe, two boot chains.

Companion documents:

- [SBC boot flow](sbc-boot.md) — the Raspberry Pi 4 boot chain in detail
- `plans/aurae-kvm-os.plan.md` / `plans/aurae-sbc-vs-kvm.plan.md` — the
  implementation plans in the repository

## Architecture & Binary

| Aspect | KVM VM | RPi 4 SBC |
|--------|--------|-----------|
| CPU | x86_64 (host passthrough) | ARM64 (4x Cortex-A72, BCM2711) |
| Kernel config | `hypervisor/guest-kernel/linux-config-x86_64` (full `.config`) | `hypervisor/guest-kernel/linux-config-arm64` (fragment merged onto the arm64 defconfig) |
| auraed target | `x86_64-unknown-linux-musl` | `aarch64-unknown-linux-musl` |
| eBPF probes | `bpfel-unknown-none` bytecode, JIT-compiled to x86_64 by the kernel | Same bytecode, JIT-compiled to ARM64 by the kernel — no build changes |

The Rust side is a plain cross-build: `make sbc-image` adds the
`aarch64-unknown-linux-musl` rustup target and builds `auraed` for it
(using `aarch64-linux-gnu-gcc` as linker on non-ARM hosts). All real
platform work is in the kernel configuration and boot chain.

## Boot Chain

| Aspect | KVM VM | RPi 4 SBC |
|--------|--------|-----------|
| Bootloader | None — QEMU `-kernel` direct boot | RPi EEPROM → `start4.elf` (GPU firmware) → U-Boot → kernel |
| Device tree | Not required (hypervisor-provided) | Required — `bcm2711-rpi-4-b.dtb` loaded by U-Boot |
| Root device | `/dev/vda` (virtio-blk) | `/dev/mmcblk0p2` (SD card) or `/dev/sda2` (USB SSD) |
| Firmware blobs | None | `start4.elf` + `fixup4.dat` are mandatory — the BCM2711 boot ROM chain cannot be bypassed. The open-source stack starts at U-Boot. |
| Initramfs | None (direct squashfs root) | None (U-Boot loads kernel + DTB; kernel mounts squashfs directly) |

Two corrections relative to earlier planning notes: the Pi 4 device tree
is `bcm2711-rpi-4-b.dtb` (`bcm2837-*` is the Pi 3), and even with U-Boot
the proprietary GPU firmware cannot be avoided on a Pi 4 — U-Boot is
itself loaded *by* `start4.elf`.

## Kernel Configuration

The ARM64 config is a merge fragment (see the header of
`hypervisor/guest-kernel/linux-config-arm64`), applied on top of `make
ARCH=arm64 defconfig` by `images/sbc/prepare.sh`. Key differences from
the x86_64 KVM config:

| Feature | x86_64 KVM | ARM64 SBC |
|---------|------------|-----------|
| Storage | virtio-blk | `CONFIG_MMC_SDHCI_IPROC` (the Pi 4 SD slot is the EMMC2 controller) + `CONFIG_MMC_BCM2835` |
| Network | virtio-net | `CONFIG_BCMGENET` (built-in gigabit Ethernet) |
| Firmware interface | ACPI | Device tree (`CONFIG_OF`), no ACPI |
| Guest support | `CONFIG_KVM_GUEST`, `CONFIG_PVH` | None (bare metal) |
| Watchdog | None (host monitors the VM) | `CONFIG_BCM2835_WDT` — hardware watchdog for headless crash recovery |
| PCI | virtio-pci | `CONFIG_PCIE_BRCMSTB` — the Pi 4 xHCI USB controller (VL805) sits behind the internal PCIe root complex; required for USB-SSD boot |
| Shared | squashfs (zstd) + overlayfs + tmpfs + devtmpfs, cgroup2, BPF JIT, IPv6 | Same |

## Image Layout

| Aspect | KVM VM | RPi 4 SBC |
|--------|--------|-----------|
| Disk format | Raw squashfs file, no partition table | MBR with two partitions |
| Partition 1 | — | FAT32 (256 MB): `start4.elf`, `fixup4.dat`, `config.txt`, `u-boot.bin`, `boot.scr`, `kernel8.img`, `bcm2711-rpi-4-b.dtb`, `cmdline.txt` |
| Partition 2 | — | squashfs rootfs (zstd) |
| Boot args | QEMU `-append` | `boot.scr` (U-Boot) / `cmdline.txt` (firmware fallback): `console=ttyS0,115200 root=/dev/mmcblk0p2 ro rootfstype=squashfs rootwait panic=-1` |

Both rootfs variants contain the same tree: the static musl `auraed` at
`/lib/auraed/auraed`, `/sbin/init` symlinked to it, PKI under
`/etc/aurae/pki`, eBPF probes under `/var/lib/aurae/ebpf`, and the
mount-point skeleton (`/dev /proc /sys /run /tmp /ephemeral`).

## Runtime (shared code)

`Pid1SystemRuntime` is identical on both platforms:

- **Mounts** — devtmpfs comes from the kernel (`CONFIG_DEVTMPFS_MOUNT`);
  auraed mounts `/dev/pts`, `/sys`, `/proc`, `/run`, cgroup2, debugfs,
  then the ephemeral layer: tmpfs on `/tmp` and `/ephemeral`, and
  overlays on `/etc` and `/var` whose upper/work dirs live on
  `/ephemeral`. Everything written at runtime is RAM-backed and vanishes
  on reboot. The overlay mounts are best-effort so a mutable dev rootfs
  still boots.
- **Network** — rtnetlink configures `eth0` with static IPv6
  `fe80::2/64`. The interface is virtio-net on KVM and BCM Genet on the
  Pi; the name and the netlink API are the same, so no code differs.
- **Power** — `reboot(2)` is universal. Poweroff on the BCM2711 goes
  through the Raspberry Pi firmware driver (`CONFIG_RASPBERRYPI_POWER`)
  instead of ACPI; the syscall interface auraed uses is unchanged.

## Resource & Security Deltas

- **RAM**: the `/etc`+`/var` overlays and `/tmp` are tmpfs. On a 2 GB
  Pi 4 budget roughly 100–200 MB for runtime state; on 4/8 GB models
  this is negligible.
- **SD wear**: the rootfs is read-only squashfs and all mutation is
  RAM-backed, so the SD card sees essentially zero writes after
  flashing.
- **Physical access**: unlike a cloud VM, anyone with physical access to
  the Pi can pull the SD card or attach a serial console. The read-only
  image protects against remote tampering, not local. Secure boot,
  dm-verity, and attestation are future work.
- **Crash recovery**: the VM is monitored by its host; the Pi is
  headless. `panic=-1` reboots on kernel panic and the BCM2835 hardware
  watchdog (`CONFIG_BCM2835_WDT`) can reset a wedged board.

## Build & Deploy

```bash
make sbc-prepare                  # kernel Image + DTB, U-Boot, RPi firmware
make pki                          # once: generate mTLS material
make sbc-image                    # cross-build auraed + assemble the disk image
make sbc-write SDCARD=/dev/sdX    # flash (destructive — check the device!)
```

Artifacts land in `/var/lib/aurae/os` (override with `os_dir=`):
`sbc/` holds the boot chain pieces, `aurae-sbc-<gitrev>.img` is the
flashable image, content-addressed by git revision.
