#!/usr/bin/env bash
# Kiểm chứng các dịch vụ Apache Airflow 3.4.0 native, cơ sở dữ liệu PostgreSQL và API sức khỏe trên loopback.
set -euo pipefail

echo "=== Airflow & PostgreSQL Verification ==="
for svc in postgresql.service cna-airflow-apiserver.service cna-airflow-scheduler.service cna-airflow-dag-processor.service; do
  systemctl is-active --quiet "$svc"
  echo "[OK] systemd ${svc} is active"
done

pg_isready -h 127.0.0.1 -p 5432
echo "[OK] PostgreSQL accepting connections on 127.0.0.1:5432"

HEALTH_JSON=$(curl -fsS http://127.0.0.1:8080/api/v2/monitor/health)
echo "$HEALTH_JSON"

python3 - "$HEALTH_JSON" <<'PY'
import json, sys
d = json.loads(sys.argv[1])
required = ("metadatabase", "scheduler", "dag_processor")
failed = [k for k in required if d.get(k, {}).get("status") != "healthy"]
if failed:
    print(f"[FAIL] Unhealthy Airflow components: {failed}", file=sys.stderr)
    sys.exit(1)
print("[OK] Airflow metadatabase, scheduler, and dag_processor are healthy")
PY

UI_CODE=$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8080/)
if [ "$UI_CODE" != "200" ]; then
  echo "[FAIL] Airflow UI returned HTTP ${UI_CODE}" >&2
  exit 1
fi
echo "[OK] Airflow UI reachable on 127.0.0.1:8080 (HTTP ${UI_CODE})"

if ss -tln | grep -E '0\.0\.0\.0:8080|\*:8080|\[::\]:8080' >/dev/null 2>&1; then
  echo "[FAIL] Port 8080 is bound on non-loopback interface" >&2
  exit 1
fi
echo "[OK] Port 8080 bound strictly to loopback"
echo "VERIFY_AIRFLOW=PASS"
