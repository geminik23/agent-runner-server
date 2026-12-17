#!/bin/sh
set -eu
export PATH=/bin:/usr/bin
/usr/bin/busybox --install -s /bin
mount -t proc proc /proc
mount -t sysfs sys /sys
mount -t devtmpfs devtmpfs /dev
ip link set lo up
chmod 1777 /tmp
umask 077
head -c 32 /dev/urandom | od -An -tx1 -v | tr -d ' \n' > /data/client-secret
chown -R 1000:1000 /data
chmod 700 /data /data/owner /data/work /data/.claude
umask 022
exec /usr/lib/systemd/systemd
