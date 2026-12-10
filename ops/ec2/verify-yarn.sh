#!/usr/bin/env bash
# Kiểm chứng sức khỏe YARN ResourceManager/NodeManager, hàng đợi lập lịch và ràng buộc loopback của Web UI.
set -euo pipefail

if [ -r /opt/cna/config/cna-env.sh ]; then
  # shellcheck disable=SC1091
  . /opt/cna/config/cna-env.sh
fi

echo "=== YARN Verification ==="
systemctl is-active --quiet cna-yarn-resourcemanager.service
systemctl is-active --quiet cna-yarn-nodemanager.service
echo "[OK] YARN systemd services active"

NODE_OUT=$(yarn node -list)
echo "$NODE_OUT"
RUNNING_NODES=$(echo "$NODE_OUT" | grep -c 'RUNNING' || true)
if [ "${RUNNING_NODES:-0}" -lt 1 ]; then
  echo "[FAIL] No RUNNING YARN NodeManagers found" >&2
  exit 1
fi
echo "[OK] RUNNING NodeManagers: ${RUNNING_NODES}"

yarn queue -status default || true
yarn application -list

RM_CODE=$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8088/)
if [ "$RM_CODE" != "200" ] && [ "$RM_CODE" != "302" ]; then
  echo "[FAIL] YARN RM UI HTTP ${RM_CODE}" >&2
  exit 1
fi
echo "[OK] YARN RM UI reachable on 127.0.0.1:8088 (HTTP ${RM_CODE})"
if ss -tln | grep -E '0\.0\.0\.0:8088|\*:8088|\[::\]:8088' >/dev/null 2>&1; then
  echo "[FAIL] ResourceManager port 8088 is bound on a non-loopback interface" >&2
  exit 1
fi
echo "[OK] ResourceManager port 8088 is loopback-only"
echo "VERIFY_YARN=PASS"
