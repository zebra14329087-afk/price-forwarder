#!/bin/bash
# Server protection for Ubuntu 22.04 / 24.04:
#  - fail2ban: bans IPs after 5 wrong SSH passwords within 10 min (1 hour,
#    repeat offenders longer, up to 1 week);
#  - unattended-upgrades: automatic security updates.
# Safe to run again. Password login is NOT disabled (you log in by password).
set -e
export DEBIAN_FRONTEND=noninteractive

echo "=== 1/3 Installing fail2ban and security updates ==="
apt-get update -qq
apt-get install -y -qq fail2ban python3-systemd unattended-upgrades >/dev/null

echo "=== 2/3 Configuring ==="
cat > /etc/fail2ban/jail.local <<'EOF'
[DEFAULT]
# 5 wrong passwords within 10 minutes -> ban for 1 hour
maxretry = 5
findtime = 10m
bantime = 1h
# repeat offenders get longer bans, up to 1 week
bantime.increment = true
bantime.maxtime = 1w
backend = systemd

[sshd]
enabled = true
port = ssh
EOF

cat > /etc/apt/apt.conf.d/20auto-upgrades <<'EOF'
APT::Periodic::Update-Package-Lists "1";
APT::Periodic::Unattended-Upgrade "1";
EOF

echo "=== 3/3 Starting ==="
systemctl enable fail2ban >/dev/null 2>&1
systemctl restart fail2ban
sleep 3
if fail2ban-client status sshd >/dev/null 2>&1; then
  echo "PROTECTION OK"
  fail2ban-client status sshd
else
  echo "PROTECTION FAILED"
  systemctl --no-pager status fail2ban | tail -n 20
  exit 1
fi
