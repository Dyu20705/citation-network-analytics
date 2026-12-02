# Troubleshooting Guide

[← Documentation Hub](README.md) · [← Getting Started](getting-started.md)

This guide covers common local development, Python, Spark, Hadoop/HDFS, data-integrity and full-run failures. Diagnose the environment first; avoid changing versions, manifests, permissions or existing data as blind workarounds.

## 1. First Diagnostic Pass

Capture the environment before modifying it:

~~~bash
git status --short
git --version
python --version
python scripts/setup_env.py --check
java -version
python -c "import pyspark; print(pyspark.__version__)"
~~~

For HDFS-backed execution, also capture:

~~~bash
which hdfs
echo "$JAVA_HOME"
echo "$HADOOP_HOME"
echo "$HADOOP_CONF_DIR"
hdfs version
hdfs getconf -confKey fs.defaultFS
hdfs dfs -ls /
~~~

Record the exact command, full traceback, operating system, runtime versions and graph run ID. Remove passwords, tokens, private keys and sensitive infrastructure details before sharing logs.

## 2. Python Version Is Too Old

**Symptoms**

- setup_env.py stops and reports that Python 3.11+ is required.
- The virtual environment uses an older interpreter than expected.
- A package installation succeeds but the project fails at runtime due to interpreter mismatch.

**Check**

~~~bash
python --version
python3 --version
~~~

On Windows:

~~~powershell
py -0p
py -3.11 --version
~~~

**Resolution**

Use Python 3.11 or later and create the virtual environment with that explicit interpreter:

~~~bash
python3.11 -m venv .venv
~~~

On Windows:

~~~powershell
py -3.11 -m venv .venv
~~~

Activate the environment and confirm python --version before installing requirements.

## 3. pip Installs into the Wrong Environment

**Symptoms**

- Installation reports success, but Python cannot import pytest, yaml or pyspark.
- which python and pip --version point to different environments.
- A globally installed package is visible outside .venv but not inside it.

**Check**

~~~bash
which python
python -m pip --version
python -m pip show pytest PyYAML pyspark
~~~

On Windows:

~~~powershell
Get-Command python
python -m pip --version
~~~

**Resolution**

Activate the intended .venv and invoke pip through the active interpreter:

~~~bash
python -m pip install -r requirements-test.txt
~~~

For Spark tests:

~~~bash
python -m pip install -r requirements-spark.txt
~~~

If the environment is inconsistent, remove and recreate only the local .venv directory. Do not remove project data or shared runtime files.

## 4. PowerShell Cannot Activate .venv

**Symptom**

PowerShell reports that script execution is disabled while running the activation script.

**Resolution**

Allow script execution for the current process only:

~~~powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\.venv\Scripts\Activate.ps1
~~~

Alternatively, avoid activation and call the virtual-environment interpreter directly:

~~~powershell
.\.venv\Scripts\python.exe -m pytest -v
~~~

## 5. Java Is Not Found

**Symptoms**

- java is not recognized or command -v java returns nothing.
- setup_env.py reports Java is unavailable.
- PySpark fails while starting its Java gateway.

**Check**

~~~bash
which java
echo "$JAVA_HOME"
java -version
~~~

On Windows:

~~~powershell
where.exe java
$env:JAVA_HOME
java -version
~~~

**Resolution**

1. Install a JDK compatible with the Spark runtime.
2. Set JAVA_HOME to the JDK root directory, not its bin directory.
3. Add the JDK bin directory to PATH.
4. Open a new terminal and run java -version again.
5. Re-run python scripts/setup_env.py --check.

The repository CI uses Java 17. The documented historical full graph run uses a different WSL Spark runtime; follow its runbook rather than assuming the local CI profile is identical.

## 6. PySpark Cannot Import or Start

**Symptoms**

- ModuleNotFoundError: No module named pyspark.
- SparkSession creation fails.
- The Java gateway process exits before returning its port.
- A Java / Spark compatibility exception appears during startup.

**Check**

~~~bash
python -c "import sys; print(sys.executable)"
python -c "import pyspark; print(pyspark.__version__)"
java -version
python scripts/setup_env.py --check
~~~

**Resolution**

1. Confirm the active Python is the interpreter where requirements-spark.txt was installed.
2. Install the repository dependency group rather than an arbitrary PySpark version.
3. Confirm Java is available in the same shell.
4. Check whether a separate Spark distribution or SPARK_HOME is overriding the expected local PySpark package.
5. Run one focused graph test before attempting a full dataset.

Do not independently upgrade Spark, PySpark and Java without verifying the compatibility matrix.

## 7. Hadoop Commands Are Not Found

**Symptoms**

- hdfs: command not found.
- start-dfs.sh is missing.
- The graph pipeline cannot resolve an HDFS filesystem URI.

**Cause**

Hadoop binaries are not installed or Hadoop environment variables are not configured. Installing requirements-test.txt or requirements-spark.txt does not install Hadoop.

**Check**

~~~bash
which hdfs
echo "$HADOOP_HOME"
echo "$HADOOP_CONF_DIR"
hdfs version
~~~

**Resolution**

1. Install or locate the Hadoop distribution required by the target environment.
2. Set HADOOP_HOME to the Hadoop installation root.
3. Add the relevant Hadoop bin and sbin directories to PATH.
4. Set HADOOP_CONF_DIR to the directory containing the effective Hadoop XML configuration.
5. Confirm the active filesystem URI:

~~~bash
hdfs getconf -confKey fs.defaultFS
~~~

Use the [Graph Construction Guide](graph/graph_construction_guide.md) for the documented WSL setup. Do not treat a local pseudo-distributed environment as proof that an AWS cluster is configured correctly.

## 8. HDFS Is in Safe Mode or Output Is Not Writable

**Symptoms**

- HDFS reports safe mode.
- Writes fail with Permission denied.
- The destination path does not exist or cannot be created.

**Check**

~~~bash
hdfs dfsadmin -safemode get
hdfs dfs -ls /
hdfs dfs -ls <parent-output-directory>
hdfs dfs -test -w <parent-output-directory>
~~~

**Resolution**

- Confirm NameNode and DataNode services are healthy.
- Confirm the filesystem has left safe mode before attempting writes.
- Confirm the effective user has the required permissions on the destination and parent directories.
- Check HDFS capacity and NameNode/DataNode logs.
- Ask the cluster administrator to resolve cluster-level permission or storage issues.

Do not disable safe mode or recursively change HDFS permissions as a blind workaround. Do not delete an existing graph output directory to force a retry.

## 9. Source Manifest or Checksum Validation Fails

**Symptoms**

Graph preflight reports one or more of:

- Missing manifest or declared input file.
- Byte-size mismatch.
- SHA-256 mismatch.
- Record-count mismatch.
- Unsupported contract version or processing status.

**Check**

1. Confirm --source-manifest points to the intended manifest.
2. Inspect the manifest's output_files entries.
3. Check that every declared file exists at the resolved path.
4. Recompute SHA-256 for the actual files and compare them with the manifest.
5. Confirm data_contract_version is 1.0.0.
6. Confirm processing_status is SUCCESS and reference_direction_status is RESOLVED.

**Resolution**

Restore or transfer the exact canonical handoff, preserving file bytes, then verify it again. If a file changes during transfer, transfer it again from the source of truth.

Do not edit a manifest to hide a mismatch, rename files to bypass preflight, or use an exploratory output as canonical without approval. See [Data Contract](data/data-contract-v1.md) and [Graph Construction Guide](graph/graph_construction_guide.md).

## 10. Citation Direction Is UNRESOLVED

**Symptoms**

- The processing manifest reports reference_direction_status as UNRESOLVED.
- The output contains unoriented reference pairs instead of citation_edges_internal.jsonl.
- Graph preflight blocks the run due to unresolved citation semantics.

**Cause**

The processor was run without the approved direction option, or without the approved contract version.

**Resolution**

After verifying the approved contract, run data processing into a new output directory with:

~~~bash
--contract-direction paper_to_ref --data-contract-version 1.0.0
~~~

The approved convention is:

~~~text
citing_paper_id -> cited_paper_id
~~~

Do not rename unoriented pairs into directed edges or guess the direction from field names.

## 11. Graph Run Is BLOCKED or FAILED

**Symptoms**

- The graph pipeline exits non-zero.
- The run is placed under failed/ rather than runs/.
- A failure.json or validation report records a blocking condition.

**Resolution workflow**

1. Record the exact command, run ID and exit code.
2. Inspect failure.json and the input_validation / graph_validation reports available for that run.
3. Classify the failure as source-manifest blocker, input/schema error, graph invariant violation, filesystem failure or Spark execution error.
4. Identify the responsible layer: data producer, graph code, configuration or infrastructure.
5. Fix the root cause.
6. Generate a new run ID and retry.

The graph CLI reports these exit-code meanings:

| Exit code | Meaning |
|---:|---|
| 0 | Successful publish |
| 1 | Execution error |
| 2 | Structural validation failure |
| 3 | Blocked run or run-ID conflict |

A diagnostic manifest under failed does not mean a valid graph was published. Preserve failed-run diagnostics for investigation. See [Graph Storage Layout](graph/graph_storage_layout.md).

## 12. Output Directory or Run ID Already Exists

**Symptoms**

- Data processing refuses to write to a non-empty output directory.
- Graph run creation reports a run-ID collision or destination already exists.

**Resolution**

- Use a new versioned output path for another data-processing run.
- Generate a new graph run ID for every graph execution or retry.
- Preserve previous successful and failed runs for traceability.

Do not use --overwrite on canonical data as a routine retry mechanism. Do not reuse or replace a published graph run ID.

## 13. Full-Data Run Is Slow or Runs Out of Memory

**Symptoms**

- The operating system terminates the process.
- Python or Spark reports memory errors.
- SQLite temporary files or graph output fill the disk.
- A full run is much slower than fixture tests.

**Check**

- Available RAM and free disk space.
- The location and size of the SQLite temporary database.
- Input/output filesystem throughput.
- Spark driver and executor logs.
- Spark partition and memory configuration.
- Whether code collects large distributed datasets to the driver.

**Resolution**

- Keep the data-processing stage streaming; do not load the complete raw dataset into a Python list or an in-memory index.
- Keep Spark operations distributed; avoid collect() on full node or edge datasets.
- Ensure local disk has room for SQLite indexes, staging outputs and temporary files.
- Measure input and output throughput before changing partition counts.
- Adjust Spark parallelism and memory according to the actual machine/cluster capacity.
- Start with synthetic fixtures or a controlled sample before rerunning a full dataset.

A successful fixture run does not predict full-dataset resource requirements. Record the runtime configuration and measured resource usage for full runs.

## 14. Tests Pass Locally but Fail in GitHub Actions

**Symptoms**

Local pytest passes, but a GitHub Actions job fails or reports different results.

**Check**

- Open the failing job in the repository Actions tab.
- Compare the Python and Java versions.
- Compare the installed dependency group and PySpark version.
- Inspect the exact command, traceback and uploaded JUnit report.
- Confirm the failing module is not relying on untracked local data or environment variables.

**Resolution**

Reproduce the corresponding CI dependency group locally, then run the failing test module. Fix the reproducibility gap rather than weakening the test or adding environment-specific skips without a reason.

CI uses synthetic fixtures and managed runners. It does not mirror the AWS cluster or certify full-data processing.

## 15. Windows / WSL Path Problems

**Symptoms**

- A file exists in Windows but cannot be found by a process running inside WSL.
- Hadoop or Spark receives a Windows drive path where a Linux path is expected.
- A local path is accidentally treated as an HDFS URI.

**Resolution**

- Run commands in the environment where the target process executes.
- In WSL, use Linux paths such as /home/... or /mnt/c/... .
- Do not pass C:\... paths directly to Linux processes.
- Distinguish local file paths / file:// URIs from HDFS URIs.
- Confirm the effective filesystem URI using hdfs getconf -confKey fs.defaultFS.
- Verify the path from the same shell and user that runs Spark.

## 16. What to Include in a Bug Report

When opening a GitHub Issue, include:

- Operating system and whether execution is native Linux, WSL or Windows.
- Python, Java, PySpark, Spark and Hadoop versions as applicable.
- Exact command and working directory.
- Complete error message / relevant traceback.
- Run ID and source manifest identity for graph failures.
- Relevant validation report, failure.json or CI job link.
- Whether the error is reproducible and the smallest steps that reproduce it.

Remove credentials, access tokens, private keys, personal data and sensitive infrastructure addresses before sharing logs.

## 17. Related Documents

- [Getting Started](getting-started.md): installation and execution walkthrough.
- [Data Contract v1.0.0](data/data-contract-v1.md): canonical data semantics.
- [Processing Usage](data/processing_usage.md): data processor CLI and artifacts.
- [Graph Data Contract](graph/graph_data_contract.md): graph schema and invariants.
- [Graph Storage Layout](graph/graph_storage_layout.md): staging, published and failed runs.
- [Graph Pipeline Runbook](graph/graph_pipeline_runbook.md): graph execution and recovery.
- [Spark Execution Report](../reports/graph/spark_execution_report.md): recorded test and full-run evidence.
