# Extraction Log — AMiner DBLP-Citation-network V10

## 1. Run and source information

- Report generated at: `2026-11-28T21:46:06+07:00`
- Dataset: AMiner DBLP-Citation-network V10
- Archive (repository-relative): `data/raw/aminer_dblp_v10/archived/dblp.v10.zip`
- Extraction directory (repository-relative): `data/raw/aminer_dblp_v10/extracted/`
- Archive size: **1,848,832,450 bytes** (1.848832450 GB; 1.721859 GiB)
- Archive SHA-256: `dde23905afdb1c5432a10d73601bfc0645e4a8950fe231b2b70bff280fad7efd`
- Evidence: [DE-02 execution evidence on GitHub Issue #4](https://github.com/Dyu20705/citation-network-analytics/issues/4#issuecomment-7194990620)

The report-generation timestamp is not asserted to be the exact extraction timestamp. Paths are repository-relative; no contributor-specific absolute paths are required.

## 2. Archive verification

The archive was checked with Python's standard-library `zipfile.ZipFile.testzip()`. The recorded command was:

```powershell
python -c "import zipfile,sys; z=zipfile.ZipFile(r'data/raw/aminer_dblp_v10/archived/dblp.v10.zip'); bad=z.testzip(); print('PASS: ZIP integrity verified' if bad is None else 'FAIL: Corrupted file: '+bad); sys.exit(0 if bad is None else 1)"
```

Observed result: **PASS: ZIP integrity verified**.

The recorded archive listing reported:

| Measurement | Value |
|---|---:|
| Total ZIP entries | 5 |
| Regular files | 4 |
| Directories | 1 |
| Uncompressed bytes | 4,381,343,395 |
| Compressed entry bytes | 1,848,831,578 |

The compressed-entry byte count is not the archive's total file size; ZIP headers and directory metadata account for the difference.

The listed member paths are confined to `dblp-ref/` and its four JSON children. A separate automated path-traversal preflight result was not retained in the execution evidence.

## 3. Extraction result and inventory

The extracted directory was observed to contain the `dblp-ref/` directory and the four JSON files listed below. The raw ZIP remained in the separate `archived/` directory.

| Relative path (from extracted directory) | Size (bytes) |
|---|---:|
| `dblp-ref/dblp-ref-0.json` | 1,293,823,315 |
| `dblp-ref/dblp-ref-1.json` | 1,524,492,609 |
| `dblp-ref/dblp-ref-2.json` | 1,467,129,164 |
| `dblp-ref/dblp-ref-3.json` | 95,898,307 |
| **Total** | **4,381,343,395** |

- Regular files: **4**
- Directories: **1** (the `dblp-ref/` directory)
- File extension: **.json** (all four files)
- Extracted size: **4,381,343,395 bytes**
- Decimal size: **4.381343395 GB** (manifest value rounded to 6 decimal places: `4.381343`)
- Binary size: **4.080444 GiB**
- The sum of file-level sizes matches the archive listing's uncompressed byte count.

The detailed file-level inventory is stored in `data/manifests/extracted_files.csv`. Its `relative_path` values are relative to the extraction directory. `modified_time` records filesystem metadata from the extraction host; it is not a content timestamp.

## 4. Evidence boundaries and limitations

- The successful `testzip()` result verifies ZIP member CRC/readability; it is not a JSON syntax or schema validation.
- The extraction directory and four output files are visible in the recorded execution evidence, and their sizes reconcile with the archive listing.
- The exact extraction command/tool and a disk-space preflight result were not retained; they are therefore not claimed here.
- A separate automated path-traversal check result was not retained. The archive listing itself shows only the expected `dblp-ref/` directory and its four child files.
- Per-extracted-file SHA-256 hashes and line counts were not collected in this inventory. The archive SHA-256 is recorded in the manifest and checksum sidecar.
- JSON parsing, schema profiling, and data-quality checks belong to the downstream DE-03/DE-04 work.

No raw dataset files are committed to Git. This log and the inventory are metadata/provenance artifacts only.
