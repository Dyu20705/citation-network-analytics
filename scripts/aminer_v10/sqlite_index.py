"""Disk-backed SQLite index for streaming paper membership and duplicate detection."""

from __future__ import annotations

import functools
import sqlite3
from pathlib import Path


class PaperIndex:
    """Disk-backed SQLite index keeping memory usage bounded during multi-pass streaming."""

    def __init__(self, db_path: Path, batch_size: int = 10000) -> None:
        self.db_path = db_path
        self.batch_size = batch_size
        self.conn = sqlite3.connect(str(db_path))
        self.conn.execute("PRAGMA journal_mode=OFF;")
        self.conn.execute("PRAGMA synchronous=OFF;")
        self.conn.execute("PRAGMA temp_store=FILE;")
        # Cap SQLite page cache to ~256 MiB so Pass 2 B-tree lookups stay hot.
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
        """Commit any pending writes and close the SQLite connection."""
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
        """Register a paper occurrence.

        Returns one of:
          - 'inserted': first time seeing this paper_id
          - 'exact_duplicate': same paper_id and same content_hash
          - 'new_conflict': same paper_id, different content_hash (transitioned to conflict)
          - 'existing_conflict': paper_id was already marked conflict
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
        """Flush pending transactions."""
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
        """Return (status, year, first_file, first_line) for a paper_id, or None."""
        return self._cached_lookup(paper_id)

    def get_papers_status_year_batch(
        self, paper_ids: list[str]
    ) -> dict[str, tuple[str, int | None]]:
        """Batch-fetch (status, year) for a list of paper_ids."""
        result: dict[str, tuple[str, int | None]] = {}
        if not paper_ids:
            return result
        # SQLite max host parameters is typically 999 or 32766; chunk at 500 for safety.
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
        """Return (conflicting_distinct_ids, conflicting_total_occurrences)."""
        cur = self.conn.execute(
            "SELECT COUNT(*), COALESCE(SUM(occurrence_count), 0) FROM papers WHERE status = 'conflict';"
        )
        row = cur.fetchone()
        return int(row[0]), int(row[1])

    def count_accepted_papers(self) -> int:
        """Return number of accepted unique paper IDs."""
        cur = self.conn.execute(
            "SELECT COUNT(*) FROM papers WHERE status = 'accepted';"
        )
        return int(cur.fetchone()[0])
