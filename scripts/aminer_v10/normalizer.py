"""Phân tích bản ghi, chuẩn hóa siêu dữ liệu bài báo và băm định danh chuẩn (canonical hash) theo Data Contract v1.0.0."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any

KNOWN_RAW_KEYS = frozenset(
    {
        "id",
        "title",
        "authors",
        "venue",
        "year",
        "n_citation",
        "references",
        "abstract",
        "abtract",
    }
)

MIN_REASONABLE_YEAR = 1800
MAX_REASONABLE_YEAR = 2030


@dataclass(frozen=True)
class RawIdCheck:
    """Kết quả kiểm tra hợp lệ cho trường `id` thô của bài báo."""

    paper_id: str | None
    error_reason: str | None


def canonical_record_hash(raw_obj: dict[str, Any]) -> str:
    """Tính mã băm SHA-256 tất định sau khi tuần tự hóa JSON theo thứ tự khóa cố định."""
    canonical_json = json.dumps(
        raw_obj,
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()


def validate_paper_id(raw_obj: dict[str, Any]) -> RawIdCheck:
    """Kiểm tra trường `id` mà không ép kiểu ngầm các giá trị sai kiểu."""
    if "id" not in raw_obj:
        return RawIdCheck(paper_id=None, error_reason="MISSING_PAPER_ID")
    raw_id = raw_obj["id"]
    if raw_id is None:
        return RawIdCheck(paper_id=None, error_reason="NULL_PAPER_ID")
    if not isinstance(raw_id, str):
        return RawIdCheck(paper_id=None, error_reason="INVALID_PAPER_ID_TYPE")
    if raw_id.strip() == "":
        return RawIdCheck(paper_id=None, error_reason="EMPTY_PAPER_ID")
    return RawIdCheck(paper_id=raw_id, error_reason=None)


def is_valid_int(value: Any) -> bool:
    """Trả về True nếu là số nguyên chuẩn; loại trừ `bool` vì trong Python `bool` kế thừa từ `int`."""
    return isinstance(value, int) and not isinstance(value, bool)


def extract_valid_year(raw_obj: dict[str, Any]) -> int | None:
    """Trích xuất trường `year` nếu là số nguyên hợp lệ, ngược lại trả về None."""
    if "year" not in raw_obj:
        return None
    val = raw_obj["year"]
    if is_valid_int(val):
        return val
    return None


def _normalize_optional_string(
    raw_obj: dict[str, Any],
    key: str,
    upper_name: str,
    flags: list[str],
    field_stats: dict[str, dict[str, int]],
    extra_fields: dict[str, Any],
) -> str | None:
    """Chuẩn hóa trường `string | null` nhưng giữ nguyên giá trị chuỗi hợp lệ (không cắt/biến đổi nội dung)."""
    if key not in raw_obj:
        flags.append(f"MISSING_{upper_name}")
        field_stats[key]["missing"] += 1
        return None
    val = raw_obj[key]
    if val is None:
        flags.append(f"NULL_{upper_name}")
        field_stats[key]["null"] += 1
        return None
    if not isinstance(val, str):
        flags.append(f"INVALID_{upper_name}_TYPE")
        field_stats[key]["invalid_type"] += 1
        extra_fields[f"_raw_{key}"] = val
        return None
    if val == "":
        flags.append(f"EMPTY_{upper_name}")
        field_stats[key]["empty"] += 1
        return ""
    field_stats[key]["valid"] += 1
    return val


def _normalize_abstract(
    raw_obj: dict[str, Any],
    flags: list[str],
    field_stats: dict[str, dict[str, int]],
    extra_fields: dict[str, Any],
) -> str | None:
    """Xử lý trường `abstract` cùng biến thể lỗi chính tả `abtract` có trong dữ liệu gốc AMiner V10."""
    has_abstract = "abstract" in raw_obj
    has_abtract = "abtract" in raw_obj

    if not has_abstract and not has_abtract:
        flags.append("MISSING_ABSTRACT")
        field_stats["abstract"]["missing"] += 1
        return None

    if has_abstract and not has_abtract:
        return _normalize_optional_string(
            raw_obj, "abstract", "ABSTRACT", flags, field_stats, extra_fields
        )

    if has_abtract and not has_abstract:
        flags.append("ABSTRACT_FROM_ABTRACT_TYPO")
        val = raw_obj["abtract"]
        if val is None:
            flags.append("NULL_ABSTRACT")
            field_stats["abstract"]["null"] += 1
            return None
        if not isinstance(val, str):
            flags.append("INVALID_ABSTRACT_TYPE")
            field_stats["abstract"]["invalid_type"] += 1
            extra_fields["_raw_abtract"] = val
            return None
        if val == "":
            flags.append("EMPTY_ABSTRACT")
            field_stats["abstract"]["empty"] += 1
            return ""
        field_stats["abstract"]["valid"] += 1
        return val

    flags.append("BOTH_ABSTRACT_AND_ABTRACT_PRESENT")
    val_abs = raw_obj["abstract"]
    val_abt = raw_obj["abtract"]

    if val_abs == val_abt:
        return _normalize_optional_string(
            raw_obj, "abstract", "ABSTRACT", flags, field_stats, extra_fields
        )

    # Bảo toàn giá trị `abtract` trong extra_fields theo Data Contract v1.0.0 để tránh mất dữ liệu thô khi hai trường khác nhau.
    extra_fields["abtract"] = val_abt
    if isinstance(val_abs, str) and val_abs != "":
        if isinstance(val_abt, str) and val_abt != "":
            flags.append("ABSTRACT_ABTRACT_CONFLICT")
        field_stats["abstract"]["valid"] += 1
        return val_abs
    if isinstance(val_abt, str) and val_abt != "":
        flags.append("ABSTRACT_FROM_ABTRACT_TYPO")
        field_stats["abstract"]["valid"] += 1
        return val_abt
    return _normalize_optional_string(
        raw_obj, "abstract", "ABSTRACT", flags, field_stats, extra_fields
    )


def normalize_paper_record(
    raw_obj: dict[str, Any],
    paper_id: str,
    field_stats: dict[str, dict[str, int]],
) -> dict[str, Any]:
    """Chuẩn hóa đối tượng JSON thô đã hợp lệ về schema bài báo chuẩn (PaperRecord)."""
    flags: list[str] = []
    extra_fields: dict[str, Any] = {}

    for k, v in raw_obj.items():
        if k not in KNOWN_RAW_KEYS:
            extra_fields[k] = v
    if extra_fields:
        flags.append("HAS_EXTRA_FIELDS")

    title = _normalize_optional_string(
        raw_obj, "title", "TITLE", flags, field_stats, extra_fields
    )
    venue = _normalize_optional_string(
        raw_obj, "venue", "VENUE", flags, field_stats, extra_fields
    )
    abstract = _normalize_abstract(raw_obj, flags, field_stats, extra_fields)

    authors: list[str] | None = None
    if "authors" not in raw_obj:
        flags.append("MISSING_AUTHORS")
        field_stats["authors"]["missing"] += 1
    else:
        raw_authors = raw_obj["authors"]
        if raw_authors is None:
            flags.append("NULL_AUTHORS")
            field_stats["authors"]["null"] += 1
        elif not isinstance(raw_authors, list) or not all(
            isinstance(a, str) for a in raw_authors
        ):
            flags.append("INVALID_AUTHORS_TYPE")
            field_stats["authors"]["invalid_type"] += 1
            extra_fields["_raw_authors"] = raw_authors
        elif len(raw_authors) == 0:
            flags.append("EMPTY_AUTHORS")
            field_stats["authors"]["empty"] += 1
            authors = []
        else:
            field_stats["authors"]["valid"] += 1
            if any(a.strip() == "" for a in raw_authors):
                flags.append("EMPTY_AUTHOR_ELEMENT")
            authors = raw_authors

    year: int | None = None
    if "year" not in raw_obj:
        flags.append("MISSING_YEAR")
        field_stats["year"]["missing"] += 1
    else:
        raw_year = raw_obj["year"]
        if raw_year is None:
            flags.append("NULL_YEAR")
            field_stats["year"]["null"] += 1
        elif not is_valid_int(raw_year):
            flags.append("INVALID_YEAR_TYPE")
            field_stats["year"]["invalid_type"] += 1
            extra_fields["_raw_year"] = raw_year
        else:
            year = raw_year
            if raw_year < MIN_REASONABLE_YEAR or raw_year > MAX_REASONABLE_YEAR:
                flags.append("OUT_OF_RANGE_YEAR")
                field_stats["year"]["out_of_range"] += 1
            else:
                field_stats["year"]["valid"] += 1

    n_citation_source: int | None = None
    if "n_citation" not in raw_obj:
        flags.append("MISSING_N_CITATION")
        field_stats["n_citation"]["missing"] += 1
    else:
        raw_ncit = raw_obj["n_citation"]
        if raw_ncit is None:
            flags.append("NULL_N_CITATION")
            field_stats["n_citation"]["null"] += 1
        elif not is_valid_int(raw_ncit):
            flags.append("INVALID_N_CITATION_TYPE")
            field_stats["n_citation"]["invalid_type"] += 1
            extra_fields["_raw_n_citation"] = raw_ncit
        elif raw_ncit < 0:
            flags.append("NEGATIVE_N_CITATION")
            field_stats["n_citation"]["negative"] += 1
            extra_fields["_raw_n_citation"] = raw_ncit
        else:
            n_citation_source = raw_ncit
            field_stats["n_citation"]["valid"] += 1

    if "references" not in raw_obj:
        flags.append("MISSING_REFERENCES")
        field_stats["references"]["missing"] += 1
    else:
        raw_refs = raw_obj["references"]
        if raw_refs is None:
            flags.append("NULL_REFERENCES")
            field_stats["references"]["null"] += 1
        elif not isinstance(raw_refs, list):
            flags.append("INVALID_REFERENCES_TYPE")
            field_stats["references"]["invalid_type"] += 1
            extra_fields["_raw_references"] = raw_refs
        elif len(raw_refs) == 0:
            flags.append("EMPTY_REFERENCES")
            field_stats["references"]["empty"] += 1
        else:
            field_stats["references"]["valid"] += 1

    extra_fields_json = (
        json.dumps(
            extra_fields,
            sort_keys=True,
            ensure_ascii=False,
            separators=(",", ":"),
        )
        if extra_fields
        else None
    )

    record: dict[str, Any] = {
        "paper_id": paper_id,
        "title": title,
        "authors": authors,
        "venue": venue,
        "year": year,
        "n_citation_source": n_citation_source,
        "abstract": abstract,
        "metadata_quality_flags": sorted(set(flags)),
        "extra_fields_json": extra_fields_json,
    }
    return record
