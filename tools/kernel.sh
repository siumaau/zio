#!/bin/bash
# Runs programs on another Linux kernel, in a virtual machine without network
# and disks.
#
#     tools/kernel.sh CACHE VERSION [FILE...] -- COMMAND
#
# VERSION is a directory of https://kernel.ubuntu.com/mainline, such as v6.12.1.
# The kernel is downloaded to CACHE once. FILEs are put into the current directory
# of COMMAND, which is a line for the shell. Needs qemu-system-x86_64, a static
# busybox, cpio, dpkg-deb and curl. MEMORY (in MiB) and PROCESSORS can be set.
set -euo pipefail
cache=$(realpath -m "$1"); version=$2; shift 2
files=()
while [ "$1" != -- ]; do files+=("$1"); shift; done
shift
kernel=$cache/$version/vmlinuz
if [ ! -s "$kernel" ]; then
    site=https://kernel.ubuntu.com/mainline/$version/amd64
    mkdir -p "$cache/$version"
    fetch() { curl -fsSL --retry 3 "$1"; }
    fetch "$site/CHECKSUMS" > "$cache/$version/CHECKSUMS"
    package=$(grep -Eo 'linux-image-unsigned-[^ ]*-generic_[^ ]*_amd64\.deb' "$cache/$version/CHECKSUMS" | sort -u | head -1)
    fetch "$site/$package" > "$cache/$version/$package"
    # The file lists SHA-1 sums as well.
    (cd "$cache/$version" && grep -E "^[0-9a-f]{64} .*$package\$" CHECKSUMS | sha256sum --check --quiet)
    dpkg-deb --fsys-tarfile "$cache/$version/$package" | tar -xO --wildcards './boot/vmlinuz-*' > "$kernel.part"
    mv "$kernel.part" "$kernel"
fi

root=$(mktemp -d)
trap 'rm -r "$root"' EXIT
mkdir -p "$root"/{bin,dev,etc,proc,sys,tmp,work}
cp "$(command -v busybox)" "$root/bin/busybox"
[ ${#files[@]} = 0 ] || cp "${files[@]}" "$root/work/"
echo '127.0.0.1 localhost' > "$root/etc/hosts"
echo 'root:x:0:0:root:/:/bin/sh' > "$root/etc/passwd"
printf '%s\n' "$*" > "$root/command"
cat > "$root/init" <<'I'
#!/bin/busybox sh
/bin/busybox --install -s /bin
export PATH=/bin HOME=/tmp
mount -t devtmpfs dev /dev
mount -t proc proc /proc
mount -t sysfs sys /sys
mount -t tmpfs tmp /tmp
mkdir /dev/shm && mount -t tmpfs shm /dev/shm
ln -s /proc/self/fd /dev/fd
ip link set lo up
ulimit -n 65536
# Not on the initial file system, which lacks some features.
cp -r /work /tmp/work && cd /tmp/work
uname -r
sh /command < /dev/null
echo "status: $?"
poweroff -f
I
chmod +x "$root/init"
(cd "$root" && find . | cpio --quiet -o -H newc) > "$cache/$version/initrd.$$"
trap 'rm -r "$root" "$cache/$version/initrd.$$"' EXIT
accelerate=()
[ -w /dev/kvm ] && accelerate=(-enable-kvm -cpu host)
output=$(qemu-system-x86_64 "${accelerate[@]}" -m "${MEMORY:-2048}" -smp "${PROCESSORS:-4}" -nic none \
    -display none -serial stdio -monitor none -no-reboot \
    -kernel "$kernel" -initrd "$cache/$version/initrd.$$" \
    -append 'console=ttyS0 quiet panic=-1' < /dev/null | tr -d '\r' | tee /dev/stderr)
# Without the line the kernel crashed.
[[ "$output" == *"status: 0"* ]]
