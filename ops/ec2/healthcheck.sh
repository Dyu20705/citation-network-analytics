#!/usr/bin/env bash
# Kiểm tra sức khỏe toàn diện (end-to-end) môi trường phát triển EC2 dùng chung của CNA.
# Trả về mã thoát khác 0 nếu bất kỳ dịch vụ bắt buộc hoặc ngưỡng tài nguyên nào không đạt.
set -u

if [ -r /opt/cna/config/cna-env.sh ]; then
  # shellcheck disable=SC1091
  . /opt/cna/config/cna-env.sh
fi

DISK_WARN_PCT="${CNA_DISK_MAX_PCT:-80}"
FAIL=0
if ! [[ "$DISK_WARN_PCT" =~ ^[0-9]+$ ]] || [ "$DISK_WARN_PCT" -lt 1 ] || [ "$DISK_WARN_PCT" -gt 100 ]; then
  echo "[FAIL] CNA_DISK_MAX_PCT must be an integer from 1 to 100; using 80 for this check"
  DISK_WARN_PCT=80
  FAIL=1
fi

mark_fail() {
  echo "[FAIL] $1"
  FAIL=1
}
mark_ok() {
  echo "[OK]   $1"
}

echo "=========================================="
echo "CNA Shared EC2 Platform Healthcheck"
echo "Timestamp (UTC): $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo "Host: $(hostname -f 2>/dev/null || hostname)"
echo "=========================================="

echo ""
echo "--- 1. CPU & Memory ---"
uptime
free -h
if command -v vmstat >/dev/null 2>&1; then
  vmstat 1 2 | tail -n 2
fi

echo ""
echo "--- 2. Disk Usage ---"
df -h /
ROOT_PCT=$(df --output=pcent / 2>/dev/null | tail -n 1 | tr -dc '0-9' || true)
if ! [[ "$ROOT_PCT" =~ ^[0-9]+$ ]]; then
  mark_fail "Unable to determine root filesystem usage; disk safety cannot be verified"
elif [ "$ROOT_PCT" -ge "$DISK_WARN_PCT" ]; then
  mark_fail "Root filesystem usage is ${ROOT_PCT}% (>= ${DISK_WARN_PCT}% threshold)"
else
  mark_ok "Root filesystem usage is ${ROOT_PCT}% (< ${DISK_WARN_PCT}% threshold)"
fi

echo ""
echo "--- 3. Systemd Services ---"
REQUIRED_SERVICES=(
  postgresql.service
  cna-hdfs-namenode.service
  cna-hdfs-datanode.service
  cna-yarn-resourcemanager.service
  cna-yarn-nodemanager.service
  cna-spark-history.service
  cna-airflow-apiserver.service
  cna-airflow-scheduler.service
  cna-airflow-dag-processor.service
)
for svc in "${REQUIRED_SERVICES[@]}"; do
  if systemctl is-active --quiet "$svc"; then
    mark_ok "systemd $svc is active"
  else
    mark_fail "systemd $svc is NOT active ($(systemctl is-active "$svc" 2>/dev/null || echo unknown))"
  fi
done

echo ""
echo "--- 4. PostgreSQL ---"
if pg_isready -h 127.0.0.1 -p 5432 >/dev/null 2>&1; then
  mark_ok "PostgreSQL accepting connections on 127.0.0.1:5432"
else
  mark_fail "PostgreSQL NOT accepting connections on 127.0.0.1:5432"
fi

echo ""
echo "--- 5. HDFS ---"
SAFEMODE=$(hdfs dfsadmin -safemode get 2>/dev/null || true)
if echo "$SAFEMODE" | grep -qi "OFF"; then
  mark_ok "HDFS safe mode is OFF"
else
  mark_fail "HDFS safe mode check failed: ${SAFEMODE:-unreachable}"
fi
NN_CODE=$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:9870/ || echo 000)
if [ "$NN_CODE" = "200" ] || [ "$NN_CODE" = "302" ]; then
  mark_ok "HDFS NameNode Web UI responding on 127.0.0.1:9870 (HTTP $NN_CODE)"
else
  mark_fail "HDFS NameNode Web UI check failed (HTTP $NN_CODE)"
fi

echo ""
echo "--- 6. YARN ---"
YARN_NODES=$(yarn node -list 2>/dev/null | grep -c 'RUNNING' || true)
if [ "${YARN_NODES:-0}" -ge 1 ]; then
  mark_ok "YARN reports ${YARN_NODES} RUNNING NodeManager(s)"
else
  mark_fail "YARN reports 0 RUNNING NodeManagers"
fi
RM_CODE=$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8088/ || echo 000)
if [ "$RM_CODE" = "200" ] || [ "$RM_CODE" = "302" ]; then
  mark_ok "YARN ResourceManager Web UI responding on 127.0.0.1:8088 (HTTP $RM_CODE)"
else
  mark_fail "YARN ResourceManager Web UI check failed (HTTP $RM_CODE)"
fi

echo ""
echo "--- 7. Spark Runtime & History Server ---"
if [ -x /opt/cna/releases/spark/bin/spark-submit ]; then
  mark_ok "Spark binary present at /opt/cna/releases/spark/bin/spark-submit"
else
  mark_fail "Spark binary missing"
fi
SHS_CODE=$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:18080/ || echo 000)
if [ "$SHS_CODE" = "200" ]; then
  mark_ok "Spark History Server Web UI responding on 127.0.0.1:18080 (HTTP $SHS_CODE)"
else
  mark_fail "Spark History Server Web UI check failed (HTTP $SHS_CODE)"
fi

echo ""
echo "--- 8. Airflow ---"
AF_HEALTH=$(curl -fsS http://127.0.0.1:8080/api/v2/monitor/health 2>/dev/null || true)
if [ -n "$AF_HEALTH" ]; then
  AF_CHECK=$(python3 -c '
import json, sys
d = json.loads(sys.argv[1])
ok = (
    d.get("metadatabase", {}).get("status") == "healthy"
    and d.get("scheduler", {}).get("status") == "healthy"
    and d.get("dag_processor", {}).get("status") == "healthy"
)
print("OK" if ok else "FAIL")
' "$AF_HEALTH" 2>/dev/null || echo FAIL)
  if [ "$AF_CHECK" = "OK" ]; then
    mark_ok "Airflow API /api/v2/monitor/health reports metadatabase, scheduler, dag_processor healthy"
  else
    mark_fail "Airflow health endpoint reported unhealthy component: $AF_HEALTH"
  fi
else
  mark_fail "Airflow health endpoint unreachable on 127.0.0.1:8080"
fi

echo ""
echo "=========================================="
if [ "$FAIL" -eq 0 ]; then
  echo "OVERALL STATUS: HEALTHY"
  exit 0
else
  echo "OVERALL STATUS: UNHEALTHY"
  exit 1
fi
