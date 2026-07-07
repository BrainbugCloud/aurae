# Aurae SBC Boot Flow (Raspberry Pi 4)

How the immutable aurae OS image boots on a Raspberry Pi 4, from power-on
to a serving `auraed`.

## Boot chain

```
 power on
    │
    ▼
 BCM2711 boot ROM ──► bootloader in EEPROM
    │                 (Raspberry Pi second-stage loader)
    ▼
 start4.elf + fixup4.dat            [FAT32 partition 1, proprietary GPU firmware]
    │  reads config.txt: arm_64bit=1, kernel=u-boot.bin, enable_uart=1
    ▼
 u-boot.bin                          [open-source from here on]
    │  runs boot.scr (compiled from images/sbc/boot.cmd):
    │    setenv bootargs console=ttyS0,115200 root=/dev/mmcblk0p2 ro
    │                    rootfstype=squashfs rootwait panic=-1
    │    fatload mmc 0:1 ${kernel_addr_r} kernel8.img
    │    fatload mmc 0:1 ${fdt_addr_r} bcm2711-rpi-4-b.dtb
    │    booti
    ▼
 Linux (ARM64 Image, CH fork 6.1.6 + linux-config-arm64 fragment)
    │  mounts squashfs on /dev/mmcblk0p2 read-only as /
    │  devtmpfs auto-mounts on /dev (CONFIG_DEVTMPFS_MOUNT)
    ▼
 /sbin/init → /lib/auraed/auraed     (PID 1, static aarch64 musl binary)
    │  mounts /dev/pts /sys /proc /run cgroup2 debugfs
    │  mounts tmpfs on /tmp and /ephemeral
    │  overlays /etc and /var (upper/work on /ephemeral → RAM-backed)
    │  configures eth0 (BCM Genet) with IPv6 fe80::2/64 via rtnetlink
    ▼
 gRPC/mTLS serving on [::]:8080
```

## Boot partition contents

| File | Origin | Role |
|------|--------|------|
| `start4.elf`, `fixup4.dat` | raspberrypi/firmware release | GPU firmware; mandatory first stage on BCM2711 |
| `config.txt` | `images/sbc/config.txt` | firmware config: 64-bit mode, hand off to U-Boot, serial console |
| `u-boot.bin` | built by `images/sbc/prepare.sh` (`rpi_4_defconfig` + `CONFIG_FS_SQUASHFS=y`, `CONFIG_CMD_SQUASHFS=y`) | open-source bootloader; can also inspect the squashfs partition for debugging |
| `boot.scr` | compiled from `images/sbc/boot.cmd` with `mkimage -T script` | U-Boot boot commands |
| `kernel8.img` | ARM64 kernel `Image` | the guest kernel |
| `bcm2711-rpi-4-b.dtb` | kernel `dtbs` build | Raspberry Pi 4 device tree (BCM2711 — *not* the `bcm2837` Pi 3 DTB) |
| `cmdline.txt` | `images/sbc/cmdline.txt` | boot args fallback if the firmware boots the kernel directly (`kernel=kernel8.img` in `config.txt`), and human-readable documentation of the canonical bootargs |

## Kernel command line

```
console=ttyS0,115200 root=/dev/mmcblk0p2 ro rootfstype=squashfs rootwait panic=-1
```

- `console=ttyS0,115200` — mini UART on GPIO 14/15, the standard Pi
  debug header console (`enable_uart=1` pins the core clock so the baud
  rate is stable).
- `root=... ro rootfstype=squashfs` — the squashfs on partition 2 is the
  immutable rootfs; `rootwait` covers slow SD card probe.
- `panic=-1` — reboot immediately on panic. Combined with the BCM2835
  hardware watchdog (`CONFIG_BCM2835_WDT=y`) a headless node recovers
  from crashes without human intervention.

## Building and flashing

```bash
make sbc-prepare                  # clone + cross-build kernel, U-Boot; fetch firmware
make pki                          # once per machine: mTLS material
make sbc-image                    # aarch64-musl auraed + eBPF + two-partition image
make sbc-write SDCARD=/dev/sdX    # dd the image to an SD card (DESTRUCTIVE)
```

`sbc-prepare` cross-compiles with `aarch64-linux-gnu-gcc` (or natively
on an ARM64 host) and installs everything into `/var/lib/aurae/os/sbc`.
`sbc-image` is rootless: the FAT partition is populated with mtools, the
partition table written with sfdisk, no loop mounts.

Host dependencies: `gcc-aarch64-linux-gnu`, `flex bison bc libssl-dev`
(kernel), `squashfs-tools dosfstools mtools util-linux` (image).

## Upgrades and rollback

Images are content-addressed (`aurae-sbc-<gitrev>.img`). The rootfs is
never written at runtime, so an upgrade is a re-flash (or, with a USB-SSD
setup, a re-image of the root partition) and a rollback is flashing the
previous artifact. The SD card sees no writes after flashing — mutable
state lives in RAM and vanishes on reboot.

## USB-SSD boot

The Pi 4 boots from USB mass storage once the EEPROM boot order includes
USB. The image layout is unchanged; only the root device differs:
change `root=/dev/mmcblk0p2` to `root=/dev/sda2` in
`images/sbc/boot.cmd` (and `cmdline.txt`) and rebuild `boot.scr` via
`make sbc-prepare`. `rootwait` already handles the slower USB probe.

## Known constraints

- **Proprietary first stage.** The BCM2711 boot ROM chain requires
  `start4.elf`/`fixup4.dat`. U-Boot cannot replace them — it is loaded
  *by* them. The fully open-source portion of the stack starts at
  U-Boot.
- **No WiFi/Bluetooth.** The BCM4345c5 radio needs non-free firmware
  blobs and is out of scope for a headless immutable node; the image
  uses the built-in Genet Ethernet only.
- **Physical access defeats immutability.** Serial console and SD-card
  removal are trivially available to anyone holding the board. Secure
  boot, dm-verity, and remote attestation are future work.
- **Poweroff semantics.** There is no ACPI; poweroff is handled by the
  Raspberry Pi firmware interface (`CONFIG_RASPBERRYPI_POWER`). auraed's
  `reboot(2)`-based power handling is unchanged; verify poweroff (vs
  reboot) behavior on hardware.
