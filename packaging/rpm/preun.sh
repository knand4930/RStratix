if [ "$1" = "0" ] && [ -d /run/systemd/system ]; then
  systemctl stop rstratix.service >/dev/null 2>&1 || true
  systemctl disable rstratix.service >/dev/null 2>&1 || true
fi
