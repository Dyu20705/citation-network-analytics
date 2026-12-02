# scripts/graph/

**Chức năng:** graph validation và materialization pipeline bằng PySpark cùng LocalFileSystem / HadoopFileSystem. Pipeline nhận canonical handoff, kiểm tra source và graph invariants, sau đó publish graph run có manifest.

**Thành phần:** pipeline.py (Spark job / CLI); schemas.py và contract.py (schema / contract metadata); validation.py (nodes, edges, unresolved references); stats.py (graph-level statistics); run_manager.py (preflight, run ID, filesystem, staging / publish / failed runs); overview.py và preview.py (preview); compare_runs.py (so sánh run).

**Trạng thái:** đã có implementation và tests cho graph preflight, schema/invariant validation, Spark materialization, reports và run management. Báo cáo ghi nhận full V2 run trên WSL với Spark/HDFS thử nghiệm.

Phạm vi hiện tại không bao gồm PageRank, degree ranking, community detection hoặc evolution analysis. Tham khảo [Graph Pipeline Runbook](../../docs/graph/graph_pipeline_runbook.md) trước khi chạy full dataset.
