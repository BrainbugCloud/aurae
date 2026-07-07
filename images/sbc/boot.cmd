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
# U-Boot boot script for the immutable aurae SBC (Raspberry Pi 4) image.
# Compiled to boot.scr by images/sbc/prepare.sh (mkimage -T script).
#
# Loads the kernel and device tree from the FAT32 boot partition (mmc 0:1)
# and mounts the squashfs on the second partition read-only as root.
# panic=-1 reboots immediately on kernel panic so the hardware watchdog
# and the boot loop, not a hung console, own crash recovery.

setenv bootargs "console=ttyS0,115200 root=/dev/mmcblk0p2 ro rootfstype=squashfs rootwait panic=-1"
fatload mmc 0:1 ${kernel_addr_r} kernel8.img
fatload mmc 0:1 ${fdt_addr_r} bcm2711-rpi-4-b.dtb
booti ${kernel_addr_r} - ${fdt_addr_r}
