#!/usr/bin/env bash
# ---------------------------------------------------------------------------- #
#                |   █████╗ ██╗   ██╗██████╗  █████╗ ███████╗ |                #
#                |  ██╔══██╗██║   ██║██╔══██╗██╔══██╗██╔════╝ |                #
#                |  ███████║██║   ██║██████╔╝███████║█████╗   |                #
#                |  ██╔══██║██║   ██║██╔══██╗██╔══██║██╔══╝   |                #
#                |  ██║  ██║╚██████╔╝██║  ██║██║  ██║███████╗ |                #
#                |  ╚═╝  ╚═╝ ╚═════╝ ╚═╝  ╚═╝╚═╝  ╚═╝╚══════╝ |                #
#                +--------------------------------------------+                #
#                                                                              #
#                         Distributed Systems Runtime                          #
# ---------------------------------------------------------------------------- #
# Copyright 2022 - 2024, the aurae contributors                                #
# SPDX-License-Identifier: Apache-2.0                                          #
# ---------------------------------------------------------------------------- #
#
# Builds the immutable aurae SBC (Raspberry Pi 4) disk image:
#
#   partition 1: FAT32 boot (RPi firmware, U-Boot, boot.scr, kernel8.img, DTB)
#   partition 2: squashfs read-only rootfs (auraed as /sbin/init)
#
# Entirely rootless: the FAT partition is populated with mtools, the
# partition table is written with sfdisk, and the squashfs is dd'd into
# place — no loop devices, no mounts.
#
# Expects the boot chain artifacts from images/sbc/prepare.sh in
# $OS_DIR/sbc and a release aarch64-musl auraed (built by `make sbc-image`).
#
# Usage: ./images/sbc/mkrootfs-sbc.sh [OS_DIR]   (default: /var/lib/aurae/os)
#
# Overridable via environment:
#   AURAED_BIN     path to the aarch64 musl auraed binary
#   AURAE_PKI_DIR  directory containing pki/ material (default /etc/aurae)
#   EBPF_DIR       directory containing the compiled eBPF probes

set -euo pipefail

OS_DIR="${1:-/var/lib/aurae/os}"
SBC_DIR="${OS_DIR}/sbc"

REPO_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
GITREV="$(git -C "${REPO_ROOT}" describe --always --dirty)"

AURAED_BIN="${AURAED_BIN:-${REPO_ROOT}/target/aarch64-unknown-linux-musl/release/auraed}"
AURAE_PKI_DIR="${AURAE_PKI_DIR:-/etc/aurae}"
EBPF_DIR="${EBPF_DIR:-${REPO_ROOT}/ebpf/target/bpfel-unknown-none/release}"

BOOT_MB=256
SECTOR=512
BOOT_START=8192 # first partition at 4 MiB, Raspberry Pi convention

for tool in mksquashfs mkfs.vfat mcopy sfdisk; do
  if ! command -v "${tool}" >/dev/null 2>&1; then
    echo "error: ${tool} not found — install squashfs-tools, dosfstools, mtools, util-linux" >&2
    exit 1
  fi
done

for f in Image bcm2711-rpi-4-b.dtb u-boot.bin boot.scr start4.elf fixup4.dat; do
  if [ ! -f "${SBC_DIR}/${f}" ]; then
    echo "error: ${SBC_DIR}/${f} missing — run 'make sbc-prepare' first" >&2
    exit 1
  fi
done

if [ ! -f "${AURAED_BIN}" ]; then
  echo "error: ${AURAED_BIN} missing — build with 'make sbc-image'" >&2
  exit 1
fi

if [ ! -f "${AURAE_PKI_DIR}/pki/server.key" ]; then
  echo "error: ${AURAE_PKI_DIR}/pki/server.key missing — run 'make pki' first" >&2
  exit 1
fi

WORK="$(mktemp -d)"
trap 'rm -rf "${WORK}"' EXIT
STAGE="${WORK}/rootfs"

# ---------------------------------------------------------------------------- #
# Stage the minimal rootfs: static auraed, PKI, eBPF probes, mount points
# ---------------------------------------------------------------------------- #

install -D -m 0755 "${AURAED_BIN}" "${STAGE}/lib/auraed/auraed"
mkdir -p "${STAGE}/sbin"
ln -s ../lib/auraed/auraed "${STAGE}/sbin/init"

# Mount-point skeleton. /dev is populated by devtmpfs, /ephemeral is the
# tmpfs backing store for the /etc and /var overlays mounted by auraed.
mkdir -p "${STAGE}"/{dev,proc,sys,run,tmp,ephemeral}
mkdir -p "${STAGE}/var/lib/aurae/ebpf"
mkdir -p "${STAGE}/etc/aurae"

cp -R "${AURAE_PKI_DIR}/pki" "${STAGE}/etc/aurae/pki"
chmod 0600 "${STAGE}/etc/aurae/pki/server.key"

if compgen -G "${EBPF_DIR}/instrument*" >/dev/null; then
  cp "${EBPF_DIR}"/instrument* "${STAGE}/var/lib/aurae/ebpf/"
else
  echo "warning: no eBPF probes in ${EBPF_DIR} — image will boot without observe probes" >&2
fi

echo "aurae" >"${STAGE}/etc/hostname"
cat >"${STAGE}/etc/hosts" <<'EOF'
127.0.0.1 localhost
::1       localhost
fe80::2   aurae
EOF
: >"${STAGE}/etc/resolv.conf"

mksquashfs "${STAGE}" "${WORK}/rootfs.squashfs" \
  -comp zstd -no-xattrs -all-root -noappend -quiet

# ---------------------------------------------------------------------------- #
# FAT32 boot partition (populated offline with mtools)
# ---------------------------------------------------------------------------- #

truncate -s "${BOOT_MB}M" "${WORK}/boot.fat"
mkfs.vfat -F 32 -n AURAEBOOT "${WORK}/boot.fat" >/dev/null

mcopy -i "${WORK}/boot.fat" "${SBC_DIR}/start4.elf" ::start4.elf
mcopy -i "${WORK}/boot.fat" "${SBC_DIR}/fixup4.dat" ::fixup4.dat
mcopy -i "${WORK}/boot.fat" "${SBC_DIR}/u-boot.bin" ::u-boot.bin
mcopy -i "${WORK}/boot.fat" "${SBC_DIR}/boot.scr" ::boot.scr
mcopy -i "${WORK}/boot.fat" "${SBC_DIR}/Image" ::kernel8.img
mcopy -i "${WORK}/boot.fat" "${SBC_DIR}/bcm2711-rpi-4-b.dtb" ::bcm2711-rpi-4-b.dtb
mcopy -i "${WORK}/boot.fat" "${REPO_ROOT}/images/sbc/config.txt" ::config.txt
mcopy -i "${WORK}/boot.fat" "${REPO_ROOT}/images/sbc/cmdline.txt" ::cmdline.txt

# ---------------------------------------------------------------------------- #
# Assemble the two-partition disk image (MBR: 0x0c FAT32-LBA + 0x83 Linux)
# ---------------------------------------------------------------------------- #

BOOT_SECTORS=$((BOOT_MB * 1024 * 1024 / SECTOR))
ROOT_START=$((BOOT_START + BOOT_SECTORS))
ROOT_BYTES=$(stat -c%s "${WORK}/rootfs.squashfs")
ROOT_SECTORS=$(((ROOT_BYTES + SECTOR - 1) / SECTOR))

IMG="${OS_DIR}/aurae-sbc-${GITREV}.img"
mkdir -p "${OS_DIR}"
rm -f "${IMG}"
truncate -s $(((ROOT_START + ROOT_SECTORS) * SECTOR)) "${IMG}"

sfdisk --quiet "${IMG}" <<EOF
label: dos
start=${BOOT_START}, size=${BOOT_SECTORS}, type=0c, bootable
start=${ROOT_START}, size=${ROOT_SECTORS}, type=83
EOF

dd if="${WORK}/boot.fat" of="${IMG}" bs="${SECTOR}" seek="${BOOT_START}" \
  conv=notrunc status=none
dd if="${WORK}/rootfs.squashfs" of="${IMG}" bs="${SECTOR}" seek="${ROOT_START}" \
  conv=notrunc status=none

echo ""
echo "Immutable SBC image: ${IMG}"
sha256sum "${IMG}"
echo "Write it with: make sbc-write SDCARD=/dev/sdX"
