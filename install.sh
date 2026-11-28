#!/bin/bash
# Installer / updater for price-forwarder (Ubuntu 22.04 / 24.04).
# Run again any time to update the program to the latest version.
set -e
REPO_RAW="https://raw.githubusercontent.com/zebra14329087-afk/price-forwarder/main"
DIR=/opt/price_forwarder

echo "=== 1/5 Installing Python ==="
apt-get update -qq
DEBIAN_FRONTEND=noninteractive apt-get install -y -qq python3 python3-venv python3-pip curl >/dev/null
mkdir -p "$DIR"

echo "=== 2/5 Downloading program ==="
curl -fsSL "$REPO_RAW/price_forwarder.py" -o "$DIR/price_forwarder.py"

echo "=== 3/5 Installing libraries ==="
[ -d "$DIR/venv" ] || python3 -m venv "$DIR/venv"
"$DIR/venv/bin/pip" install -q -U pip setuptools wheel
"$DIR/venv/bin/pip" install -q -U telethon

echo "=== 4/5 Settings ==="
if [ ! -f "$DIR/.env" ]; then
  read -rp "API_ID (number from my.telegram.org): " API_ID </dev/tty
  read -rp "API_HASH (32 chars from my.telegram.org): " API_HASH </dev/tty
  read -rp "BOT_TOKEN (control bot token from @BotFather): " BOT_TOKEN </dev/tty
  read -rp "Parser bot username (example: @my_parser_bot): " BOT </dev/tty
  printf 'API_ID=%s\nAPI_HASH=%s\nBOT_TOKEN=%s\nPARSER_BOT=%s\nTIMEZONE=Europe/Moscow\nSCAN_LIMIT=300\nFORWARD_DELAY=1.5\n' \
    "$API_ID" "$API_HASH" "$BOT_TOKEN" "$BOT" > "$DIR/.env"
  chmod 600 "$DIR/.env"
else
  echo "Settings already exist ($DIR/.env), keeping them."
fi
if ! grep -q '^SERVER_HINT=' "$DIR/.env"; then
  echo "SERVER_HINT=root@$(hostname -I | awk '{print $1}')" >> "$DIR/.env"
fi

echo "=== 5/5 Telegram login ==="
if [ ! -f "$DIR/user.session" ]; then
  echo "Enter your phone as +7..., then the code Telegram sends you."
  cd "$DIR" && "$DIR/venv/bin/python" price_forwarder.py --login </dev/tty
  chmod 600 "$DIR"/*.session
else
  echo "Already logged in, skipping."
fi

cat > /etc/systemd/system/price_forwarder.service <<SVC
[Unit]
Description=Telegram price forwarder
After=network-online.target
Wants=network-online.target

[Service]
WorkingDirectory=$DIR
ExecStart=$DIR/venv/bin/python $DIR/price_forwarder.py
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
SVC
systemctl daemon-reload
systemctl enable price_forwarder >/dev/null 2>&1
systemctl restart price_forwarder
sleep 5
systemctl --no-pager status price_forwarder | head -n 3
echo
echo "DONE! Open your control bot in Telegram and press /start"
