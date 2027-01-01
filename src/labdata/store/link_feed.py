"""GEO/SRA paper link-feed adapter for ``labpaper`` over :class:`BuildReader`.

Implements the structural ``LinkFeed`` and ``AccessionLinkFeed`` protocols expected by
``labpaper`` without importing it. Every DuckDB query runs through :class:`BuildReader`'s
capped connection, never an uncapped ``duckdb.connect()``.
"""

from __future__ import annotations

import os
import re
from collections.abc import Iterable
from pathlib import Path
from types import TracebackType
from typing import Self

from labdata.exceptions import NotAStoreError, StoreBuildError
from labdata.store.layout import HOLDINGS, LINKS_BY_TO, sql_string
from labdata.store.model import kind_of, norm_doi
from labdata.store.reader import BuildReader, build_path, current_path
from labdata.store.root import open_store

#: Held record types whose paper links enter the paper store.
_RECORD_TYPES = ("GEO Series", "BioProject")
_PAPER_PREFIXES = ("PMID:", "DOI:")
_PMID_RE = re.compile(r"(?:PMID:)?(\d+)")


def _normalize_paper_key(text: str) -> tuple[str, bool]:
    """Return ``(normalized_key, is_pmid)`` for a ``PMID:<n>`` or ``DOI:<doi>`` target.

    Raises
    ------
    ValueError
        If ``text`` is neither a PMID nor a DOI.
    """
    stripped = text.strip()
    if match := _PMID_RE.fullmatch(stripped):
        return match.group(1), True
    doi = norm_doi(stripped)
    if not doi.startswith("10.") or "/" not in doi:
        raise ValueError(f"not a PMID or a DOI: {text!r}")
    return doi, False


class StoreLinkFeed:
    """Read-only GEO/SRA paper link feed backed by a capped :class:`BuildReader`.

    Structurally satisfies ``labpaper.links.LinkFeed`` and
    ``labpaper.links.AccessionLinkFeed`` with no runtime dependency on ``labpaper``.
    Use as a context manager or call :meth:`close` to release the DuckDB connection.

    Parameters
    ----------
    root : str or os.PathLike
        Path to the GEO/SRA store root.
    build : pathlib.Path or None
        Explicit build folder; defaults to the store marker's current build.
    reader : BuildReader or None
        Pre-built reader to wrap; when provided, :meth:`close` leaves it open.
    """

    def __init__(
        self,
        root: str | os.PathLike[str],
        *,
        build: Path | None = None,
        reader: BuildReader | None = None,
    ) -> None:
        self.root = Path(root).expanduser().absolute()
        if reader is not None:
            self._reader: BuildReader | None = reader
            self._owns_reader = False
        elif build is not None:
            self._reader = BuildReader(build)
            self._owns_reader = True
        else:
            try:
                self._reader = BuildReader(current_path(self.root))
            except NotAStoreError:
                self._reader = None
            self._owns_reader = True

    @property
    def reader(self) -> BuildReader | None:
        """The underlying :class:`BuildReader`, or ``None`` if the store has no build."""
        return self._reader

    def version(self) -> str | None:
        """Return the current build ID, or ``None`` when the store names no build."""
        return None if self._reader is None else self._reader.build_id

    def linked_papers(self) -> dict[str, set[str]]:
        """Return ``{paper_key: {source, ...}}`` for papers linked by held Series and BioProjects.

        Applies GEO Series target filtering from :func:`labdata.store.gaps.build_targets` when
        available, drops DOI links on accessions that also link a valid PMID, and runs strictly
        through :attr:`BuildReader.connection`.
        """
        if self._reader is None:
            return {}
        build = self._reader.path
        target_series = _target_series(self.root, build)
        types = ", ".join(sql_string(t) for t in _RECORD_TYPES)
        found = self._reader.connection.execute(
            f'SELECT l."from", l."to", l.source, h.type '
            f"FROM read_parquet({sql_string(str(LINKS_BY_TO.path(build)))}) l "
            f"JOIN read_parquet({sql_string(str(HOLDINGS.path(build)))}) h "
            'ON h.accession = l."from" '
            f"WHERE h.type IN ({types}) "
            "AND (l.\"to\" LIKE 'PMID:%' OR l.\"to\" LIKE 'DOI:%')"
        ).fetchall()

        parsed: list[tuple[str, str, bool, str]] = []
        for src, dst, source, record_type in found:
            if (
                record_type == "GEO Series"
                and target_series is not None
                and src not in target_series
            ):
                continue
            try:
                key, is_pmid = _normalize_paper_key(str(dst))
            except ValueError:
                continue
            parsed.append((str(src), key, is_pmid, str(source)))

        with_pmid = {src for src, _key, is_pmid, _source in parsed if is_pmid}
        out: dict[str, set[str]] = {}
        for src, key, is_pmid, source in parsed:
            if not is_pmid and src in with_pmid:
                continue
            out.setdefault(key, set()).add(source)
        return out

    def papers_for_accessions(
        self,
        accessions: Iterable[str],
    ) -> dict[str, dict[str, set[str]]]:
        """Map each matched accession to ``{paper_key: {source, ...}}`` via :meth:`BuildReader.links`.

        Parameters
        ----------
        accessions : iterable of str
            GEO/SRA accessions to look up.

        Returns
        -------
        dict of str to dict of str to set of str
            Normalized accession mapped to its normalized paper keys and link sources;
            accessions with no paper links are omitted.

        Raises
        ------
        AccessionError
            If an accession is malformed.
        """
        order = [a.strip().upper() for a in accessions]
        for accession in order:
            kind_of(accession)
        if not order or self._reader is None:
            return {}

        wanted = set(order)
        grouped: dict[str, dict[str, set[str]]] = {}
        for src, dst, _relation, source in self._reader.links(wanted):
            if src not in wanted or not dst.startswith(_PAPER_PREFIXES):
                continue
            try:
                key, _is_pmid = _normalize_paper_key(dst)
            except ValueError:
                continue
            grouped.setdefault(src, {}).setdefault(key, set()).add(source)
        return {acc: grouped[acc] for acc in dict.fromkeys(order) if acc in grouped}

    def close(self) -> None:
        """Close the owned :class:`BuildReader` DuckDB connection, if opened."""
        if self._owns_reader and self._reader is not None:
            self._reader.close()

    def __enter__(self) -> Self:
        """Enter the link-feed context manager."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Close the owned reader connection on exit."""
        self.close()


def paper_link_feed(
    root: str | os.PathLike[str] | None = None,
    *,
    build_id: str | None = None,
) -> StoreLinkFeed:
    """Open a :class:`StoreLinkFeed` for the configured or given GEO/SRA store.

    Parameters
    ----------
    root : str or os.PathLike or None
        Store root; defaults to ``LABDATA_STORE``, then the per-user pointer file.
    build_id : str or None
        Explicit build ID under ``builds/``; defaults to the store marker's current build.

    Returns
    -------
    StoreLinkFeed
        A read-only paper link feed over the build's capped :class:`BuildReader`.

    Raises
    ------
    StoreNotConfiguredError
        If no store root is configured.
    NotAStoreError
        If ``root`` has no ``labdata-store.toml``.
    """
    store = open_store(root)
    build = None if build_id is None else build_path(store.root, build_id)
    return StoreLinkFeed(store.root, build=build)


def _target_series(root: Path, build: Path) -> set[str] | None:
    """Return the build's target Series set, or ``None`` when no target list is present."""
    from labdata.store import gaps

    try:
        return gaps.build_targets(root, build)
    except StoreBuildError:
        return None
