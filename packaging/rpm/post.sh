getent group rstratix >/dev/null || groupadd -r rstratix
getent passwd rstratix >/dev/null || useradd -r -g rstratix -d /var/lib/rstratix -s /sbin/nologin rstratix
install -d -o rstratix -g rstratix -m 0750 /var/lib/rstratix /var/log/rstratix
install -d -m 0755 /etc/rstratix/conf.d
[ -d /run/systemd/system ] && systemctl daemon-reload >/dev/null 2>&1 || true
# $1 = 1: first installation. Upgrades ($1 >= 2) restart a running node in postun.sh.
if [ "$1" = "1" ]; then
  echo "RStratix installed. Start it with: sudo rstratix start   (enable at boot: sudo rstratix enable)"
  echo "Then create your administrator token (there are no users yet): sudo rstratix generate --token"
  echo "Dashboard: http://127.0.0.1:7480   Optional: sudo rstratix component install monitoring logging"
fi
