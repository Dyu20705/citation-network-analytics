#!/usr/bin/env bash
# Thu thập kiểm kê trực tiếp về hệ điều hành, CPU/RAM, lưu trữ, cổng mạng và phiên bản runtime trên máy chủ EC2 CNA.
set -euo pipefail

if [ -r /opt/cna/config/cna-env.sh ]; then
  # shellcheck disable=SC1091
  . /opt/cna/config/cna-env.sh
fi

echo "=========================================="
echo "CNA EC2 Preflight & Inventory Check"
echo "Timestamp (UTC): $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo "Host: $(hostname -f 2>/dev/null || hostname)"
echo "=========================================="

echo ""
echo "--- OS & Kernel ---"
grep -E '^(PRETTY_NAME|VERSION_ID)=' /etc/os-release || true
uname -a
uptime

echo ""
echo "--- CPU, Memory & Swap ---"
lscpu | grep -E 'Architecture|CPU\(s\)|Model name|Thread|Core|Socket' || true
free -h
swapon --show || true

echo ""
echo "--- Disk & Filesystems ---"
lsblk -o NAME,SIZE,TYPE,FSTYPE,MOUNTPOINT
df -hT /

echo ""
echo "--- Listening Loopback / Network Ports ---"
ss -tulnp | grep -E ':(22|5432|8042|8080|8088|9000|9870|18080)\b' || true

echo ""
echo "--- Installed Runtime Versions ---"
echo -n "Java: "
java -version 2>&1 | head -n 1 || echo "not found"
echo "JAVA_HOME=${JAVA_HOME:-unset}"

echo -n "Project Python: "
if [ -x /opt/cna/environments/project-py311/bin/python ]; then
  /opt/cna/environments/project-py311/bin/python --version
  /opt/cna/environments/project-py311/bin/python -c "import pyspark, pytest, yaml; print('  pyspark:', pyspark.__version__, 'pytest:', pytest.__version__, 'pyyaml:', yaml.__version__)" 2>/dev/null || true
else
  echo "missing (/opt/cna/environments/project-py311)"
fi

echo -n "Hadoop: "
if command -v hadoop >/dev/null 2>&1; then
  hadoop version | head -n 1
else
  echo "not in PATH"
fi

echo -n "Spark: "
if command -v spark-submit >/dev/null 2>&1; then
  spark-submit --version 2>&1 | grep -E 'version|Using Scala' | head -n 2 || true
else
  echo "not in PATH"
fi

echo -n "Airflow: "
if [ -x /opt/cna/environments/airflow-3.4/bin/airflow ]; then
  /opt/cna/environments/airflow-3.4/bin/airflow version 2>/dev/null | tail -n 1
else
  echo "missing (/opt/cna/environments/airflow-3.4)"
fi

echo -n "PostgreSQL: "
if command -v psql >/dev/null 2>&1; then
  psql --version
else
  echo "not installed"
fi

echo -n "Git: "
git --version 2>/dev/null || echo "not installed"

echo ""
echo "--- Team Accounts & /opt/cna Permissions ---"
getent group cna-dev || echo "group cna-dev missing"
ls -ld /opt/cna /opt/cna/shared /opt/cna/workspaces /opt/cna/environments /opt/cna/releases /opt/cna/releases/dags 2>/dev/null || true
