"""Chỉ mục SQLite lưu trên đĩa phục vụ kiểm tra tập bài báo và phát hiện trùng lặp theo chế độ streaming."""

from __future__ import annotations

import functools
import sqlite3
from pathlib import Path


class PaperIndex:
    """Chỉ mục SQLite trên đĩa giúp giới hạn bộ nhớ RAM trong quá trình streaming nhiều lượt."""

    def __init__(self, db_path: Path, batch_size: int = 10000) -> None:
        self.db_path = db_path
        self.batch_size = batch_size
        self.conn = sqlite3.connect(str(db_path))
        # Chỉ mục tạm sẽ bị xóa sau khi pipeline hoàn tất nên tắt journal/fsync để tối ưu tốc độ ghi Pass 1.
        self.conn.execute("PRAGMA journal_mode=OFF;")
        self.conn.execute("PRAGMA synchronous=OFF;")
        self.conn.execute("PRAGMA temp_store=FILE;")
        # Giới hạn page cache khoảng 256 MiB để giữ nóng cây B-tree khi tra cứu tham chiếu ở Pass 2.
        self.conn.execute("PRAGMA cache_size=-262144;")
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS papers (
                paper_id TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                content_hash TEXT NOT NULL,
                year INTEGER,
                first_file TEXT NOT NULL,
                first_line INTEGER NOT NULL,
                occurrence_count INTEGER NOT NULL DEFAULT 1
            ) WITHOUT ROWID;
            """
        )
        self.conn.commit()
        self._pending_ops = 0
        self._cached_lookup = functools.lru_cache(maxsize=262144)(self._lookup_uncached)

    def close(self) -> None:
        """Ghi nốt giao dịch đang chờ và đóng kết nối SQLite."""
        self._cached_lookup.cache_clear()
        self.conn.commit()
        self.conn.close()

    def register_paper(
        self,
        paper_id: str,
        content_hash: str,
        year: int | None,
        source_file: str,
        line_number: int,
    ) -> str:
        """Đăng ký một lần xuất hiện của `paper_id` để phân loại trùng lặp và xung đột nội dung.

        Giá trị trả về:
          - 'inserted': lần đầu gặp `paper_id`.
          - 'exact_duplicate': cùng `paper_id` và cùng `content_hash`.
          - 'new_conflict': cùng `paper_id` nhưng khác `content_hash` (chuyển sang trạng thái `conflict`).
          - 'existing_conflict': `paper_id` đã bị đánh dấu `conflict` trước đó.
        """
        cur = self.conn.execute(
            "SELECT status, content_hash FROM papers WHERE paper_id = ?;",
            (paper_id,),
        )
        row = cur.fetchone()
        if row is None:
            self.conn.execute(
                """
                INSERT INTO papers (
                    paper_id, status, content_hash, year,
                    first_file, first_line, occurrence_count
                ) VALUES (?, 'accepted', ?, ?, ?, ?, 1);
                """,
                (paper_id, content_hash, year, source_file, line_number),
            )
            outcome = "inserted"
        else:
            existing_status, existing_hash = row
            if existing_status == "conflict":
                self.conn.execute(
                    "UPDATE papers SET occurrence_count = occurrence_count + 1 WHERE paper_id = ?;",
                    (paper_id,),
                )
                outcome = "existing_conflict"
            elif existing_hash == content_hash:
                self.conn.execute(
                    "UPDATE papers SET occurrence_count = occurrence_count + 1 WHERE paper_id = ?;",
                    (paper_id,),
                )
                outcome = "exact_duplicate"
            else:
                self.conn.execute(
                    """
                    UPDATE papers
                    SET status = 'conflict', occurrence_count = occurrence_count + 1
                    WHERE paper_id = ?;
                    """,
                    (paper_id,),
                )
                outcome = "new_conflict"

        self._pending_ops += 1
        if self._pending_ops >= self.batch_size:
            self.conn.commit()
            self._pending_ops = 0
        return outcome

    def flush(self) -> None:
        """Đẩy toàn bộ giao dịch chờ xuống đĩa và làm sạch bộ nhớ đệm tra cứu."""
        self.conn.commit()
        self._pending_ops = 0
        self._cached_lookup.cache_clear()

    def _lookup_uncached(self, paper_id: str) -> tuple[str, int | None, str, int] | None:
        cur = self.conn.execute(
            "SELECT status, year, first_file, first_line FROM papers WHERE paper_id = ?;",
            (paper_id,),
        )
        return cur.fetchone()

    def get_paper_info(self, paper_id: str) -> tuple[str, int | None, str, int] | None:
        """Trả về `(status, year, first_file, first_line)` của `paper_id`, hoặc `None` nếu không tồn tại."""
        return self._cached_lookup(paper_id)

    def get_papers_status_year_batch(
        self, paper_ids: list[str]
    ) -> dict[str, tuple[str, int | None]]:
        """Tra cứu theo lô `(status, year)` cho danh sách `paper_ids`."""
        result: dict[str, tuple[str, int | None]] = {}
        if not paper_ids:
            return result
        # Giới hạn tham số truy vấn SQLite (SQLITE_MAX_VARIABLE_NUMBER) mặc định là 999 trên nhiều bản build; chia lô 500 để an toàn.
        for i in range(0, len(paper_ids), 500):
            chunk = paper_ids[i : i + 500]
            placeholders = ",".join("?" for _ in chunk)
            cur = self.conn.execute(
                f"SELECT paper_id, status, year FROM papers WHERE paper_id IN ({placeholders});",
                chunk,
            )
            for pid, status, year in cur:
                result[pid] = (status, year)
        return result

    def count_conflict_stats(self) -> tuple[int, int]:
        """Trả về `(số_paper_id_xung_đột, tổng_số_bản_ghi_xung_đột)`."""
        cur = self.conn.execute(
            "SELECT COUNT(*), COALESCE(SUM(occurrence_count), 0) FROM papers WHERE status = 'conflict';"
        )
        row = cur.fetchone()
        return int(row[0]), int(row[1])

    def count_accepted_papers(self) -> int:
        """Trả về tổng số `paper_id` duy nhất đạt trạng thái `accepted`."""
        cur = self.conn.execute(
            "SELECT COUNT(*) FROM papers WHERE status = 'accepted';"
        )
        return int(cur.fetchone()[0])
