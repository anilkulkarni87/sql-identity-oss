"""Unconstrained embedded Knowledge Base ingestion and retrieval (`idr_context.kb`).

Indexes Markdown, TXT, YAML, JSON, and optional PDF documents into a local SQLite
FTS5 index (with pure-Python token-overlap fallback when FTS5 is unavailable).
Documents do not need to reference `golden_profiles` or warehouse columns.
"""

from __future__ import annotations

import hashlib
import os
import re
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

DEFAULT_INDEX_RELPATH = ".idr_kb/index.sqlite"
SUPPORTED_EXTENSIONS = frozenset({".md", ".markdown", ".txt", ".yaml", ".yml", ".json", ".pdf"})
_IGNORED_DIRS = frozenset({".git", ".idr_kb", "__pycache__", "node_modules", ".venv", "venv"})
_HEADING_RE = re.compile(r"^(#{1,6})\s+(.+?)\s*$")
_TOKEN_RE = re.compile(r"[A-Za-z0-9_]+")


def _split_window(text: str, max_chars: int, overlap: int) -> List[str]:
    """Split a long block of text into overlapping windows along paragraph/line breaks."""
    cleaned = text.strip()
    if not cleaned:
        return []
    if len(cleaned) <= max_chars:
        return [cleaned]

    step_overlap = max(0, min(overlap, max_chars // 2))
    chunks: List[str] = []
    start = 0
    n = len(cleaned)
    while start < n:
        end = min(n, start + max_chars)
        if end < n:
            split_at = cleaned.rfind("\n\n", start + max_chars // 3, end)
            if split_at == -1:
                split_at = cleaned.rfind("\n", start + max_chars // 3, end)
            if split_at == -1:
                split_at = cleaned.rfind(" ", start + max_chars // 3, end)
            if split_at > start:
                end = split_at
        piece = cleaned[start:end].strip()
        if piece:
            chunks.append(piece)
        if end >= n:
            break
        next_start = max(start + 1, end - step_overlap)
        start = next_start
    return chunks


def _extract_markdown_sections(text: str, fallback_title: str) -> List[Tuple[str, str]]:
    """Split Markdown text into `(heading_breadcrumb, body)` pairs."""
    stack: List[Tuple[int, str]] = []
    sections: List[Tuple[str, str]] = []
    buf: List[str] = []
    current_heading = fallback_title

    for line in text.splitlines():
        match = _HEADING_RE.match(line)
        if match:
            body = "\n".join(buf).strip()
            if body:
                sections.append((current_heading, body))
            buf = []
            level = len(match.group(1))
            title = match.group(2).strip().rstrip("#").strip()
            while stack and stack[-1][0] >= level:
                stack.pop()
            if title:
                stack.append((level, title))
            current_heading = " > ".join(item[1] for item in stack) or fallback_title
        else:
            buf.append(line)

    tail = "\n".join(buf).strip()
    if tail:
        sections.append((current_heading, tail))
    if not sections and text.strip():
        sections.append((fallback_title, text.strip()))
    return sections


def chunk_text(
    text: str,
    rel_path: str,
    max_chars: int = 1200,
    overlap: int = 150,
) -> List[Dict[str, Any]]:
    """Split document text into structured chunks preserving heading context."""
    ext = Path(rel_path).suffix.lower()
    fallback_title = Path(rel_path).stem or rel_path

    if ext in (".md", ".markdown"):
        sections = _extract_markdown_sections(text, fallback_title)
    else:
        sections = [(fallback_title, text.strip())] if text.strip() else []

    out: List[Dict[str, Any]] = []
    idx = 0
    for heading, body in sections:
        for piece in _split_window(body, max_chars=max_chars, overlap=overlap):
            out.append(
                {
                    "chunk_index": idx,
                    "rel_path": rel_path,
                    "heading": heading,
                    "content": piece,
                }
            )
            idx += 1
    return out


def _read_document_text(path: Path) -> Tuple[Optional[str], Optional[str]]:
    """Read text from a supported document, returning `(text, warning)`."""
    ext = path.suffix.lower()
    if ext == ".pdf":
        try:
            from pypdf import PdfReader  # type: ignore[import-not-found]
        except ImportError:
            return None, f"Skipped PDF '{path.name}': install 'pypdf' to index PDF documents."
        try:
            reader = PdfReader(str(path))
            pages = [(page.extract_text() or "").strip() for page in reader.pages]
            return "\n\n".join(p for p in pages if p), None
        except Exception as exc:
            return None, f"Skipped unreadable PDF '{path.name}': {exc}"

    try:
        return path.read_text(encoding="utf-8"), None
    except UnicodeDecodeError:
        return path.read_text(encoding="utf-8", errors="replace"), (
            f"Decoded '{path.name}' with replacement characters."
        )


def _sanitize_fts_query(query: str) -> str:
    """Convert arbitrary user text into a safe FTS5 query without syntax errors."""
    tokens: List[str] = []
    seen = set()
    for raw in _TOKEN_RE.findall(query or ""):
        low = raw.lower()
        if low not in seen:
            seen.add(low)
            tokens.append(f'"{raw}"')
    return " OR ".join(tokens)


class KnowledgeStore:
    """Embedded SQLite FTS5 knowledge store for unconstrained domain documents."""

    def __init__(self, root_dir: str | Path, index_path: str | Path | None = None):
        self.root_dir = Path(root_dir).resolve()
        if not self.root_dir.exists() or not self.root_dir.is_dir():
            raise ValueError(f"Knowledge directory does not exist: {self.root_dir}")

        if index_path is None:
            self.index_path = (self.root_dir / DEFAULT_INDEX_RELPATH).resolve()
        else:
            self.index_path = Path(index_path).resolve()

        self.index_path.parent.mkdir(parents=True, exist_ok=True)
        self._has_fts5 = False
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.index_path))
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        return conn

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS documents (
                    rel_path TEXT PRIMARY KEY,
                    sha256 TEXT NOT NULL,
                    ext TEXT NOT NULL,
                    char_count INTEGER NOT NULL,
                    chunk_count INTEGER NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS chunks (
                    chunk_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    rel_path TEXT NOT NULL REFERENCES documents(rel_path) ON DELETE CASCADE,
                    chunk_index INTEGER NOT NULL,
                    heading TEXT NOT NULL,
                    content TEXT NOT NULL
                )
                """
            )
            try:
                conn.execute(
                    """
                    CREATE VIRTUAL TABLE IF NOT EXISTS chunks_fts USING fts5(
                        rel_path,
                        heading,
                        content,
                        content='chunks',
                        content_rowid='chunk_id'
                    )
                    """
                )
                self._has_fts5 = True
            except sqlite3.OperationalError:
                self._has_fts5 = False

    def _discover_files(self) -> List[Path]:
        files: List[Path] = []
        for dirpath, dirnames, filenames in os.walk(self.root_dir):
            dirnames[:] = sorted(
                d for d in dirnames if not d.startswith(".") and d not in _IGNORED_DIRS
            )
            for fname in sorted(filenames):
                if fname.startswith("."):
                    continue
                fpath = Path(dirpath) / fname
                if fpath.resolve() == self.index_path:
                    continue
                if fpath.suffix.lower() in SUPPORTED_EXTENSIONS:
                    files.append(fpath)
        return files

    def _rebuild_fts(self, conn: sqlite3.Connection) -> None:
        if not self._has_fts5:
            return
        conn.execute("INSERT INTO chunks_fts(chunks_fts) VALUES('rebuild')")

    def ingest(self, max_chars: int = 1200, overlap: int = 150) -> Dict[str, Any]:
        """Incrementally index documents under `root_dir` using SHA-256 change detection."""
        files = self._discover_files()
        warnings: List[str] = []
        indexed_docs = 0
        skipped_unchanged = 0
        removed_docs = 0
        now_iso = datetime.now(timezone.utc).isoformat()

        with self._connect() as conn:
            existing = {
                row["rel_path"]: row["sha256"]
                for row in conn.execute("SELECT rel_path, sha256 FROM documents").fetchall()
            }
            seen_paths = set()
            changed = False

            for fpath in files:
                rel_path = fpath.relative_to(self.root_dir).as_posix()
                raw_bytes = fpath.read_bytes()
                digest = hashlib.sha256(raw_bytes).hexdigest()

                if existing.get(rel_path) == digest:
                    seen_paths.add(rel_path)
                    skipped_unchanged += 1
                    continue

                text, warn = _read_document_text(fpath)
                if warn:
                    warnings.append(warn)
                if text is None:
                    continue

                seen_paths.add(rel_path)
                chunks = chunk_text(text, rel_path, max_chars=max_chars, overlap=overlap)
                conn.execute("DELETE FROM chunks WHERE rel_path = ?", (rel_path,))
                conn.execute("DELETE FROM documents WHERE rel_path = ?", (rel_path,))
                conn.execute(
                    """
                    INSERT INTO documents(rel_path, sha256, ext, char_count, chunk_count, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (rel_path, digest, fpath.suffix.lower(), len(text), len(chunks), now_iso),
                )
                for chunk in chunks:
                    conn.execute(
                        """
                        INSERT INTO chunks(rel_path, chunk_index, heading, content)
                        VALUES (?, ?, ?, ?)
                        """,
                        (rel_path, chunk["chunk_index"], chunk["heading"], chunk["content"]),
                    )
                indexed_docs += 1
                changed = True

            stale_paths = sorted(set(existing) - seen_paths)
            for rel_path in stale_paths:
                conn.execute("DELETE FROM chunks WHERE rel_path = ?", (rel_path,))
                conn.execute("DELETE FROM documents WHERE rel_path = ?", (rel_path,))
                removed_docs += 1
                changed = True

            if changed:
                self._rebuild_fts(conn)

            total_docs = int(conn.execute("SELECT COUNT(*) FROM documents").fetchone()[0])
            total_chunks = int(conn.execute("SELECT COUNT(*) FROM chunks").fetchone()[0])

        return {
            "root_dir": str(self.root_dir),
            "index_path": str(self.index_path),
            "indexed_docs": indexed_docs,
            "skipped_unchanged": skipped_unchanged,
            "removed_docs": removed_docs,
            "total_docs": total_docs,
            "total_chunks": total_chunks,
            "fts5_enabled": self._has_fts5,
            "warnings": warnings,
        }

    def ensure_ingested(self) -> None:
        """Ingest documents if the index currently contains zero documents."""
        with self._connect() as conn:
            count = int(conn.execute("SELECT COUNT(*) FROM documents").fetchone()[0])
        if count == 0:
            self.ingest()

    def search(
        self,
        query: str,
        limit: int = 6,
        path_prefix: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """Search indexed chunks by relevance using FTS5 BM25 or token-overlap fallback."""
        clean_limit = max(1, min(int(limit), 50))
        fts_query = _sanitize_fts_query(query)
        if not fts_query:
            return []

        prefix_clean = (path_prefix or "").strip().lstrip("/")
        with self._connect() as conn:
            if self._has_fts5:
                where_extra = " AND c.rel_path LIKE ?" if prefix_clean else ""
                params: List[Any] = [fts_query]
                if prefix_clean:
                    params.append(f"{prefix_clean}%")
                params.append(clean_limit)
                rows = conn.execute(
                    f"""
                    SELECT
                        c.chunk_id,
                        c.rel_path,
                        c.chunk_index,
                        c.heading,
                        c.content,
                        bm25(chunks_fts) AS rank_score
                    FROM chunks_fts
                    JOIN chunks c ON c.chunk_id = chunks_fts.rowid
                    WHERE chunks_fts MATCH ?{where_extra}
                    ORDER BY rank_score ASC, c.chunk_id ASC
                    LIMIT ?
                    """,
                    params,
                ).fetchall()
                return [
                    {
                        "chunk_id": int(r["chunk_id"]),
                        "rel_path": str(r["rel_path"]),
                        "chunk_index": int(r["chunk_index"]),
                        "heading": str(r["heading"]),
                        "content": str(r["content"]),
                        "score": round(-float(r["rank_score"]), 4),
                    }
                    for r in rows
                ]

            q_tokens = {t.lower() for t in _TOKEN_RE.findall(query or "")}
            rows = conn.execute(
                "SELECT chunk_id, rel_path, chunk_index, heading, content FROM chunks"
            ).fetchall()
            scored: List[Dict[str, Any]] = []
            for r in rows:
                rel_path = str(r["rel_path"])
                if prefix_clean and not rel_path.startswith(prefix_clean):
                    continue
                hay = f"{r['heading']} {r['content']}".lower()
                hits = sum(1 for tok in q_tokens if tok in hay)
                if hits > 0:
                    scored.append(
                        {
                            "chunk_id": int(r["chunk_id"]),
                            "rel_path": rel_path,
                            "chunk_index": int(r["chunk_index"]),
                            "heading": str(r["heading"]),
                            "content": str(r["content"]),
                            "score": float(hits),
                        }
                    )
            scored.sort(key=lambda item: (-item["score"], item["chunk_id"]))
            return scored[:clean_limit]

    def list_documents(self) -> List[Dict[str, Any]]:
        """List all indexed documents with chunk counts and timestamps."""
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT rel_path, ext, char_count, chunk_count, sha256, updated_at
                FROM documents
                ORDER BY rel_path ASC
                """
            ).fetchall()
        return [
            {
                "rel_path": str(r["rel_path"]),
                "ext": str(r["ext"]),
                "char_count": int(r["char_count"]),
                "chunk_count": int(r["chunk_count"]),
                "sha256": str(r["sha256"]),
                "updated_at": str(r["updated_at"]),
            }
            for r in rows
        ]

    def get_document(self, rel_path: str, max_chars: int = 16000) -> Dict[str, Any]:
        """Safely retrieve a document within `root_dir`, rejecting path traversal."""
        raw_rel = str(rel_path or "").strip()
        if not raw_rel:
            raise ValueError("rel_path is required")
        candidate = (self.root_dir / raw_rel).resolve()
        try:
            normalized_rel = candidate.relative_to(self.root_dir).as_posix()
        except ValueError as exc:
            raise ValueError(f"Path '{rel_path}' escapes knowledge root directory") from exc
        if not candidate.exists() or not candidate.is_file():
            raise ValueError(f"Document not found: {normalized_rel}")
        if candidate.suffix.lower() not in SUPPORTED_EXTENSIONS:
            raise ValueError(f"Unsupported document type: {candidate.suffix}")

        text, warn = _read_document_text(candidate)
        if text is None:
            raise ValueError(warn or f"Unable to read document: {normalized_rel}")
        limit = max(1, int(max_chars))
        truncated = len(text) > limit
        return {
            "rel_path": normalized_rel,
            "char_count": len(text),
            "truncated": truncated,
            "content": text[:limit],
            "warning": warn,
        }


def ingest_directory(
    root_dir: str | Path,
    index_path: str | Path | None = None,
    max_chars: int = 1200,
    overlap: int = 150,
) -> Dict[str, Any]:
    """Convenience entrypoint to ingest a knowledge directory in one call."""
    store = KnowledgeStore(root_dir=root_dir, index_path=index_path)
    return store.ingest(max_chars=max_chars, overlap=overlap)
