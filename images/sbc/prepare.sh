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
# Builds the ARM64 (Raspberry Pi 4) boot chain for the immutable aurae SBC
# image and installs the artifacts into $OS_DIR/sbc:
#
#   Image (-> kernel8.img)   ARM64 kernel, CH fork ch-6.1.6, config fragment
#   bcm2711-rpi-4-b.dtb      Raspberry Pi 4 device tree blob
#   u-boot.bin               U-Boot (rpi_4_defconfig + squashfs support)
#   boot.scr                 compiled U-Boot boot script (images/sbc/boot.cmd)
#   start4.elf, fixup4.dat   Raspberry Pi GPU firmware (required by the
#                            BCM2711 boot ROM chain, even with U-Boot)
#
# Cross-compiles from any host; requires aarch64-linux-gnu-gcc (unless the
# host is aarch64), git, curl, and the usual kernel build dependencies
# (flex, bison, bc, libssl-dev).
#
# Usage: ./images/sbc/prepare.sh [OS_DIR]     (default: /var/lib/aurae/os)

set -euo pipefail

OS_DIR="${1:-/var/lib/aurae/os}"
SBC_DIR="${OS_DIR}/sbc"

VM_KERNEL="${VM_KERNEL:-6.1.6}"
UBOOT_VERSION="${UBOOT_VERSION:-v2024.01}"
RPI_FIRMWARE_TAG="${RPI_FIRMWARE_TAG:-1.20240424}"
JOBS="${JOBS:-$(nproc)}"

REPO_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
GUEST_KERNEL_DIR="${REPO_ROOT}/hypervisor/guest-kernel"
KERNEL_SRC="${GUEST_KERNEL_DIR}/linux-cloud-hypervisor-arm64"
UBOOT_SRC="${GUEST_KERNEL_DIR}/u-boot"
FIRMWARE_DIR="${GUEST_KERNEL_DIR}/rpi-firmware"

if [ "$(uname -m)" = "aarch64" ]; then
  CROSS_COMPILE="${CROSS_COMPILE:-}"
else
  CROSS_COMPILE="${CROSS_COMPILE:-aarch64-linux-gnu-}"
  if ! command -v "${CROSS_COMPILE}gcc" >/dev/null 2>&1; then
    echo "error: ${CROSS_COMPILE}gcc not found — install gcc-aarch64-linux-gnu" >&2
    exit 1
  fi
fi

mkdir -p "${SBC_DIR}"

# ---------------------------------------------------------------------------- #
# ARM64 kernel: arm64 defconfig + linux-config-arm64 fragment
# ---------------------------------------------------------------------------- #

if [ ! -d "${KERNEL_SRC}" ]; then
  git clone --depth 1 https://github.com/cloud-hypervisor/linux.git \
    -b "ch-${VM_KERNEL}" "${KERNEL_SRC}"
fi

make -C "${KERNEL_SRC}" ARCH=arm64 CROSS_COMPILE="${CROSS_COMPILE}" defconfig
(
  cd "${KERNEL_SRC}"
  ./scripts/kconfig/merge_config.sh -m .config \
    "${GUEST_KERNEL_DIR}/linux-config-arm64"
)
make -C "${KERNEL_SRC}" ARCH=arm64 CROSS_COMPILE="${CROSS_COMPILE}" olddefconfig
make -C "${KERNEL_SRC}" ARCH=arm64 CROSS_COMPILE="${CROSS_COMPILE}" \
  -j "${JOBS}" Image dtbs

cp "${KERNEL_SRC}/arch/arm64/boot/Image" "${SBC_DIR}/Image"
cp "${KERNEL_SRC}/arch/arm64/boot/dts/broadcom/bcm2711-rpi-4-b.dtb" \
  "${SBC_DIR}/bcm2711-rpi-4-b.dtb"

# ---------------------------------------------------------------------------- #
# U-Boot: rpi_4_defconfig + squashfs so the loader can read the root partition
# ---------------------------------------------------------------------------- #

if [ ! -d "${UBOOT_SRC}" ]; then
  git clone --depth 1 https://source.denx.de/u-boot/u-boot.git \
    -b "${UBOOT_VERSION}" "${UBOOT_SRC}"
fi

make -C "${UBOOT_SRC}" CROSS_COMPILE="${CROSS_COMPILE}" rpi_4_defconfig
cat >>"${UBOOT_SRC}/.config" <<'EOF'
CONFIG_FS_SQUASHFS=y
CONFIG_CMD_SQUASHFS=y
EOF
make -C "${UBOOT_SRC}" CROSS_COMPILE="${CROSS_COMPILE}" olddefconfig
make -C "${UBOOT_SRC}" CROSS_COMPILE="${CROSS_COMPILE}" -j "${JOBS}"

cp "${UBOOT_SRC}/u-boot.bin" "${SBC_DIR}/u-boot.bin"

# Compile the boot script with the freshly built mkimage.
"${UBOOT_SRC}/tools/mkimage" -A arm64 -T script -C none \
  -n "aurae SBC boot" -d "${REPO_ROOT}/images/sbc/boot.cmd" \
  "${SBC_DIR}/boot.scr"

# ---------------------------------------------------------------------------- #
# Raspberry Pi GPU firmware: the BCM2711 boot ROM chain (EEPROM ->
# start4.elf) is non-optional; the open-source stack starts at U-Boot.
# ---------------------------------------------------------------------------- #

mkdir -p "${FIRMWARE_DIR}"
for f in start4.elf fixup4.dat; do
  if [ ! -f "${FIRMWARE_DIR}/${f}" ]; then
    curl -fsSL \
      "https://github.com/raspberrypi/firmware/raw/${RPI_FIRMWARE_TAG}/boot/${f}" \
      -o "${FIRMWARE_DIR}/${f}"
  fi
  cp "${FIRMWARE_DIR}/${f}" "${SBC_DIR}/${f}"
done

echo ""
echo "SBC boot chain artifacts installed in ${SBC_DIR}:"
(cd "${SBC_DIR}" && sha256sum Image bcm2711-rpi-4-b.dtb u-boot.bin boot.scr start4.elf fixup4.dat)
