#!/bin/sh
set -eu
[ "$(id -u)" = 0 ] || { echo "Root required" >&2; exit 1; }
device=$(readlink -f "${EIRVAH_DATA_DEVICE:?}")
target=/var/lib/docker
marker=/var/lib/eirvah-bootstrap/storage.uuid
[ -b "$device" ] && [ "$(lsblk -dnro TYPE "$device")" = disk ] || { echo "Expected a dedicated data disk" >&2; exit 1; }
[ "$(blockdev --getsize64 "$device")" -ge 536870912000 ] || { echo "Expected approximately 512 GiB data disk" >&2; exit 1; }
uuid=$(blkid -s UUID -o value "$device" || true)
if [ -f "$marker" ]; then
    [ -n "$uuid" ] && [ "$uuid" = "$(cat "$marker")" ] || { echo "Disk identity changed; refusing adoption" >&2; exit 1; }
else
    [ "${EIRVAH_ALLOW_FORMAT:-0}" = 1 ] || { echo "Blank disk formatting is opt-in" >&2; exit 1; }
    [ -z "$uuid" ] && [ "$(lsblk -nr -o NAME "$device" | wc -l)" -eq 1 ] || { echo "Refusing existing filesystem or partitions" >&2; exit 1; }
    [ -z "$(lsblk -nr -o MOUNTPOINT "$device" | tr -d '[:space:]')" ] || { echo "Refusing mounted disk" >&2; exit 1; }
    [ -z "$(wipefs --noheadings "$device")" ] || { echo "Refusing existing disk signatures" >&2; exit 1; }
    [ ! -d "$target" ] || [ -z "$(ls -A "$target")" ] || { echo "Existing Docker data must not be hidden" >&2; exit 1; }
    mkfs.ext4 -L eirvah-openstack "$device"
    uuid=$(blkid -s UUID -o value "$device")
    umask 077
    printf '%s\n' "$uuid" > "$marker"
fi
[ "$(blkid -s TYPE -o value "$device")" = ext4 ] || { echo "Unexpected disk format" >&2; exit 1; }
mkdir -p "$target"
if mountpoint -q "$target"; then
    [ "$(findmnt -rn -o UUID --target "$target")" = "$uuid" ] || { echo "Unexpected mounted Docker volume" >&2; exit 1; }
else
    [ -z "$(ls -A "$target")" ] || { echo "Refusing to hide existing Docker files" >&2; exit 1; }
    if grep -Eq '^[^#]+[[:space:]]/var/lib/docker[[:space:]]' /etc/fstab; then
        grep -Fq "UUID=$uuid /var/lib/docker ext4 defaults 0 2" /etc/fstab || { echo "Conflicting fstab mount" >&2; exit 1; }
    else
        printf 'UUID=%s /var/lib/docker ext4 defaults 0 2\n' "$uuid" >> /etc/fstab
    fi
    mount "$target"
fi
