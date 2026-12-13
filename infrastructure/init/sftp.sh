#!/bin/sh
set -eu
umask 077
mkdir -p /data/files/inbound /etc/ssh/authorized_keys /run/sshd
chmod 0755 /data /data/files /etc/ssh/authorized_keys
grep -q "^transfer:" /etc/group || addgroup -S transfer
for name in depositor collector; do
    id "$name" >/dev/null 2>&1 || adduser -S -D -H -G transfer -h /inbound -s /bin/sh "$name"
    cp "/run/secrets/$name" "/etc/ssh/authorized_keys/$name"
    chmod 0644 "/etc/ssh/authorized_keys/$name"
done
if [ -f /run/secrets/exporter ]; then
    id exporter >/dev/null 2>&1 || adduser -S -D -H -h /outbound -s /bin/sh exporter
    install -m 0644 /run/secrets/exporter /etc/ssh/authorized_keys/exporter
    mkdir -p /data/files/outbound
    chown exporter /data/files/outbound
    chmod 0700 /data/files/outbound
fi
chown depositor:transfer /data/files/inbound
chmod 0750 /data/files/inbound
if [ -f /run/secrets/host_key ]; then
    install -m 0600 /run/secrets/host_key /data/host_key
    ssh-keygen -y -f /data/host_key > /data/host_key.pub
elif [ ! -e /data/host_key ]; then
    ssh-keygen -q -t ed25519 -N '' -f /data/host_key
fi
exec /usr/sbin/sshd.pam -D -e -f /etc/ssh/edep.conf
