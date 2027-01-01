"""Tests for the GEO/SRA paper link-feed adapter (labdata.store.link_feed)."""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from labdata.exceptions import AccessionError
from labdata.store import StoreLinkFeed, gaps, init_store, layout, paper_link_feed, targets

SNAPSHOT_DATE = "2026-11-01"


def _make_store(
    root: Path,
    links: list[tuple[str, str, str, str]],
    *,
    not_targets: Iterable[str] = (),
    with_targets: bool = True,
    build_id: str = "b1",
) -> Path:
    """Write a minimal GEO/SRA store under ``root`` with one build."""
    build = root / "builds" / build_id
    build.mkdir(parents=True)
    (root / "labdata-store.toml").write_text(
        f'format_version = 1\nbuild = "{build_id}"\n', encoding="utf-8"
    )
    con = duckdb.connect()
    try:
        if links:
            values = ", ".join(
                f"({layout.sql_string(f)}, {layout.sql_string(t)}, "
                f"{layout.sql_string(rel)}, {layout.sql_string(src)})"
                for f, t, rel, src in links
            )
            rows = f'SELECT * FROM (VALUES {values}) v("from", "to", relation, source)'
        else:
            rows = layout.LINKS_BY_FROM.empty()
        for table in (layout.LINKS_BY_FROM, layout.LINKS_BY_TO):
            layout.write(con, table, table.path(build), rows)

        accessions = sorted({f for f, _, _, _ in links})
        if accessions:
            held = ", ".join(
                f"({layout.sql_string(a)}, "
                f"{layout.sql_string('GEO Series' if a.startswith('GSE') else 'BioProject')})"
                for a in accessions
            )
            held_sql = f"SELECT * FROM (VALUES {held}) v(accession, type)"
        else:
            held_sql = layout.HOLDINGS.empty()
        layout.write(con, layout.HOLDINGS, layout.HOLDINGS.path(build), held_sql)

        if with_targets:
            layout.write(
                con,
                layout.GAPS,
                layout.GAPS.path(build),
                layout.GAPS.empty(),
                {gaps.DATE_KEY: SNAPSHOT_DATE},
            )
            skip = set(not_targets)
            series = sorted({f for f, _, _, _ in links if f.startswith("GSE") and f not in skip})
            out = targets.list_path(root, SNAPSHOT_DATE)
            out.parent.mkdir(parents=True, exist_ok=True)
            pq.write_table(
                pa.table(
                    {
                        "accession": series,
                        "gdstype": ["x"] * len(series),
                        "bioproject": [""] * len(series),
                    },
                    schema=targets.SCHEMA,
                ),
                out,
            )
    finally:
        con.close()
    return root


def test_link_feed_version_and_linked_papers_uses_capped_reader_and_filters_targets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = _make_store(
        tmp_path / "store",
        [
            ("GSE1", "PMID:39637862", "PubMed", "SOFT"),
            # Same accession also has a DOI link -> DOI must be dropped in favour of PMID.
            ("GSE1", "DOI:10.1101/2024.01.15.575678", "DOI", "SOFT Series_web_link"),
            # DOI-only target Series -> kept, normalized to lowercase.
            ("GSE2", "DOI:10.1038/S41586-024-00001-1", "DOI", "SOFT Series_citation"),
            # Non-target GEO Series -> excluded by gaps.build_targets.
            ("GSE3", "PMID:99999999", "PubMed", "SOFT"),
            # Held BioProject -> always kept even though it is not a GEO Series.
            ("PRJNA1", "PMID:39637862", "PubMed", "BioProject XML"),
            ("PRJNA2", "DOI:10.1101/2024.02.02.111111", "DOI", "BioProject XML"),
            # Malformed paper target -> ignored cleanly.
            ("GSE2", "DOI:not-a-doi", "DOI", "SOFT Series_web_link"),
        ],
        not_targets={"GSE3"},
    )

    connect_calls: list[dict[str, object]] = []
    real_connect = duckdb.connect

    def spy_connect(*args: object, **kwargs: object) -> duckdb.DuckDBPyConnection:
        connect_calls.append(dict(kwargs))
        return real_connect(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(duckdb, "connect", spy_connect)

    with paper_link_feed(store) as feed:
        assert isinstance(feed, StoreLinkFeed)
        assert feed.version() == "b1"
        linked = feed.linked_papers()

    assert linked == {
        "39637862": {"SOFT", "BioProject XML"},
        "10.1038/s41586-024-00001-1": {"SOFT Series_citation"},
        "10.1101/2024.02.02.111111": {"BioProject XML"},
    }
    # Strictly one capped BuildReader DuckDB connection was opened — zero uncapped bypasses.
    assert len(connect_calls) == 1
    config = connect_calls[0].get("config")
    assert isinstance(config, dict)
    assert "memory_limit" in config
    assert "threads" in config


def test_link_feed_works_without_target_list_and_when_no_build(tmp_path: Path) -> None:
    # Subset-style build without gaps/target list still yields held Series and BioProject links.
    subset_store = _make_store(
        tmp_path / "subset",
        [
            ("GSE10", "PMID:12345678", "PubMed", "SOFT"),
            ("PRJNA10", "DOI:10.1101/2025.01.01.000001", "DOI", "BioProject XML"),
        ],
        with_targets=False,
        build_id="b1-subset",
    )
    with paper_link_feed(subset_store) as feed:
        assert feed.version() == "b1-subset"
        assert feed.linked_papers() == {
            "12345678": {"SOFT"},
            "10.1101/2025.01.01.000001": {"BioProject XML"},
        }

    # Newly initialized store with no build yet returns None and empty dicts.
    empty_store = tmp_path / "empty"
    init_store(empty_store)
    with paper_link_feed(empty_store) as feed:
        assert feed.version() is None
        assert feed.linked_papers() == {}
        assert feed.papers_for_accessions(["GSE10"]) == {}


def test_link_feed_papers_for_accessions(tmp_path: Path) -> None:
    store = _make_store(
        tmp_path / "store",
        [
            ("GSE1", "PMID:39637862", "PubMed", "SOFT"),
            ("GSE1", "DOI:10.1101/2024.01.15.575678", "DOI", "SOFT Series_web_link"),
            ("GSE1", "GSM1", "sample", "SOFT"),
            ("PRJNA1", "PMID:39637862", "PubMed", "BioProject XML"),
        ],
    )
    with paper_link_feed(store) as feed:
        by_acc = feed.papers_for_accessions(["gse1", "PRJNA1", "GSE999"])
        assert feed.reader is not None
        assert feed.reader.calls["links"] == 1
        assert by_acc == {
            "GSE1": {
                "39637862": {"SOFT"},
                "10.1101/2024.01.15.575678": {"SOFT Series_web_link"},
            },
            "PRJNA1": {"39637862": {"BioProject XML"}},
        }
        with pytest.raises(AccessionError):
            feed.papers_for_accessions(["NOT_AN_ACCESSION"])


def test_link_feed_context_manager_closes_connection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = _make_store(
        tmp_path / "store",
        [("GSE1", "PMID:39637862", "PubMed", "SOFT")],
    )
    opened = 0
    real_connect = duckdb.connect

    def spy_connect(*args: object, **kwargs: object) -> duckdb.DuckDBPyConnection:
        nonlocal opened
        opened += 1
        return real_connect(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(duckdb, "connect", spy_connect)

    # Closing an unused feed never opens DuckDB lazily.
    with paper_link_feed(store) as unused:
        assert unused.version() == "b1"
    assert opened == 0

    # Closing a used feed closes its DuckDB connection cleanly and is idempotent.
    with paper_link_feed(store) as used:
        assert used.linked_papers() == {"39637862": {"SOFT"}}
        assert used.reader is not None
        assert used.reader._con is not None
    assert opened == 1
    assert used.reader is not None
    assert used.reader._con is None
    used.close()


def test_link_feed_integrates_with_labpaper_sync_links(tmp_path: Path) -> None:
    labpaper = pytest.importorskip("labpaper")
    store = _make_store(
        tmp_path / "geo-store",
        [
            ("GSE1", "PMID:39637862", "PubMed", "SOFT"),
            ("GSE1", "DOI:10.1101/2024.01.15.575678", "DOI", "SOFT Series_web_link"),
            ("GSE2", "DOI:10.1038/S41586-024-00001-1", "DOI", "SOFT Series_citation"),
            # BioProject placeholder (<100_000, BioProject XML only) is filtered by labpaper.
            ("PRJNA1", "PMID:12345", "PubMed", "BioProject XML"),
        ],
    )
    paper_root = tmp_path / "paper-store"
    labpaper.init_store(paper_root)

    with (
        paper_link_feed(store) as feed,
        labpaper.StoreLifecycle(paper_root, lock_timeout=5.0) as lifecycle,
    ):
        assert isinstance(feed, labpaper.LinkFeed)
        assert isinstance(feed, labpaper.AccessionLinkFeed)
        result = lifecycle.sync_links(feed)

    assert result.feed_version == "b1"
    assert result.added == 2
    assert result.placeholders_skipped == 1
    with labpaper.open_paper_store(paper_root) as reader:
        assert reader.paper("39637862").pmid == 39637862
        assert reader.paper("10.1038/s41586-024-00001-1").doi == "10.1038/s41586-024-00001-1"
