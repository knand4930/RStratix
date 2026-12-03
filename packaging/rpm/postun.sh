[ -d /run/systemd/system ] && systemctl daemon-reload >/dev/null 2>&1 || true
# $1 >= 1: upgrade (the new version is installed). A running node is restarted so that it runs
# the new version; data, tokens and settings are kept. A stopped node stays stopped.
if [ "$1" -ge 1 ] 2>/dev/null && [ -d /run/systemd/system ]; then
  restarted=""
  for u in $(systemctl list-units --type=service --state=active --no-legend --plain 'rstratix.service' 'rstratix@*.service' 2>/dev/null | awk '{print $1}'); do
    if systemctl try-restart "$u" >/dev/null 2>&1; then restarted="$restarted $u"
    else echo "warning: $u did not restart; see: sudo rstratix status   and   sudo journalctl -u $u" >&2; fi
  done
  if [ -n "$restarted" ]; then echo "RStratix upgraded. Restarted:$restarted"
  else echo "RStratix upgraded. It is not running; start it with: sudo rstratix start"; fi
fi
true
