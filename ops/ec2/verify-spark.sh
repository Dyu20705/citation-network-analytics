#!/usr/bin/env bash
# Kiểm chứng thực thi Spark-on-YARN, ghi/đọc vòng khép kín trên HDFS và sức khỏe Spark History Server.
set -euo pipefail

if [ -r /opt/cna/config/cna-env.sh ]; then
  # shellcheck disable=SC1091
  . /opt/cna/config/cna-env.sh
fi

DEPLOY_MODE="${1:-client}"
if [ "$DEPLOY_MODE" != "client" ] && [ "$DEPLOY_MODE" != "cluster" ]; then
  echo "Usage: $0 [client|cluster]" >&2
  exit 2
fi

USER_NAME="$(id -un)"
TS="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_PATH="hdfs://localhost:9000/cna/staging/verify-spark-${DEPLOY_MODE}-${USER_NAME}-${TS}"
SMOKE_SCRIPT="/opt/cna/scripts/spark-smoke-test.py"

echo "=== Spark Verification (user=${USER_NAME}, deploy_mode=${DEPLOY_MODE}) ==="
test -x /opt/cna/releases/spark/bin/spark-submit
test -r "$SMOKE_SCRIPT"
systemctl is-active --quiet cna-spark-history.service

SHS_CODE=$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:18080/)
if [ "$SHS_CODE" != "200" ]; then
  echo "[FAIL] Spark History Server UI HTTP ${SHS_CODE}" >&2
  exit 1
fi
echo "[OK] Spark History Server reachable on 127.0.0.1:18080 (HTTP ${SHS_CODE})"

EXTRA_ARGS=()
if [ "$DEPLOY_MODE" = "cluster" ]; then
  EXTRA_ARGS+=(--conf spark.driver.host=localhost --conf spark.driver.bindAddress=0.0.0.0)
fi

spark-submit \
  --master yarn \
  --deploy-mode "$DEPLOY_MODE" \
  "${EXTRA_ARGS[@]}" \
  "$SMOKE_SCRIPT" \
  --output "$OUT_PATH"

hdfs dfs -test -e "${OUT_PATH}/_SUCCESS"
hdfs dfs -ls "$OUT_PATH"
hdfs dfs -rm -r -f "$OUT_PATH" >/dev/null
echo "[OK] Spark-on-YARN (${DEPLOY_MODE}) synthetic smoke test passed and cleaned up"
echo "VERIFY_SPARK=PASS"
