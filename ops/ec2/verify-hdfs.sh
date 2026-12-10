#!/usr/bin/env bash
# Kiểm chứng trạng thái NameNode/DataNode HDFS, cấu trúc thư mục dự án và quyền đọc/ghi của người dùng hiện tại.
set -euo pipefail

if [ -r /opt/cna/config/cna-env.sh ]; then
  # shellcheck disable=SC1091
  . /opt/cna/config/cna-env.sh
fi

USER_NAME="$(id -un)"
PROBE_PATH="/cna/staging/verify_hdfs_${USER_NAME}_$$.txt"

echo "=== HDFS Verification (user=${USER_NAME}) ==="
systemctl is-active --quiet cna-hdfs-namenode.service
systemctl is-active --quiet cna-hdfs-datanode.service
echo "[OK] HDFS systemd services active"

SAFEMODE=$(hdfs dfsadmin -safemode get)
echo "$SAFEMODE"
echo "$SAFEMODE" | grep -qi "OFF"

hdfs dfsadmin -report | sed -n '1,25p'

REQUIRED_DIRS=(
  /cna
  /cna/raw
  /cna/processed
  /cna/staging
  /cna/graph
  /cna/graph/runs
  /cna/analytics
  /cna/evolution
  /spark-logs
)
for d in "${REQUIRED_DIRS[@]}"; do
  hdfs dfs -test -d "$d"
done
echo "[OK] All required HDFS project directories exist"

cleanup() {
  hdfs dfs -rm -f "$PROBE_PATH" >/dev/null 2>&1 || true
}
trap cleanup EXIT

printf 'cna-hdfs-verify-%s\n' "$USER_NAME" | hdfs dfs -put -f - "$PROBE_PATH"
hdfs dfs -cat "$PROBE_PATH" | grep -qx "cna-hdfs-verify-${USER_NAME}"
echo "[OK] HDFS write/read/cleanup verified at ${PROBE_PATH}"

NN_CODE=$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:9870/)
if [ "$NN_CODE" != "200" ] && [ "$NN_CODE" != "302" ]; then
  echo "[FAIL] NameNode UI HTTP ${NN_CODE}" >&2
  exit 1
fi
echo "[OK] NameNode UI reachable on 127.0.0.1:9870 (HTTP ${NN_CODE})"
echo "VERIFY_HDFS=PASS"
