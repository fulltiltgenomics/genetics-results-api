"""Startup validation that every configured data file is reachable.

Run before the server accepts traffic so a missing/misconfigured data file fails
startup loudly instead of surfacing as a 500 on the first request that touches it.

Two kinds of checks run concurrently in a thread pool and ALL failures are
collected before raising, so one run reports every problem at once:

  - tabix header check (`tabix -H`) for every fixed/combined tabix-indexed file.
    This also proves the .tbi/.csi index loads, not just that the object exists.
    For the credible-set files the header read back is also compared column by
    column against the schema-derived header (see app.config.credible_sets), since
    a cross-resource response is emitted positionally under the first file's header.
  - existence check (fsspec) for the non-tabix mapping files.

The cell-type expression release is checked after those, through its pointer, because the
directory it names is not known statically (`_check_cell_type_expression_release`).
The protein structure release is checked the same way but only ever warns
(`_check_protein_structure_release`): it is optional and must never stop the server.
The trait embedding release is not checked here at all, for the same reason: loading it
(app.services.trait_embeddings) is the check, and a release it refuses leaves the routes at 503.

Per-phenotype files addressed by `prefix` + <phenotype> + `suffix` are NOT
enumerable statically (thousands per resource, set unknown), so they are not
header-checked here. The end-to-end range smoke query in app.server's lifespan
exercises the combined cross-resource query path instead.
"""

import concurrent.futures
import logging

import fsspec

from app.services.gcloud_tabix_base import GCloudTabixBase

logger = logging.getLogger(__name__)

# tabix -H opens a network connection (and subprocess) per file; bound the fan-out.
# 32 lets the ~65 fixed files clear in ~2 waves without spawning one subprocess per
# file at once (per-call latency, not worker count, is the real floor here).
_MAX_WORKERS = 32


TabixCheck = tuple[str, str, list[bytes] | None]


def _collect_tabix_files() -> list[TabixCheck]:
    """Collect (label, gs_path, expected_header) for every fixed/combined tabix file.

    expected_header is None where only readability is checked. Per-phenotype
    prefix/suffix files are intentionally excluded (see module docstring). Paths shared
    by several datasets (e.g. the EXT combined credible-set file) are deduped so tabix
    runs once per unique file.
    """
    import app.config.common as common
    from app.config.chromatin_peaks import chromatin_peaks_data
    from app.config.coloc import coloc
    from app.config.credible_sets import cs_file_header, cs_qtl_file_header
    from app.config.credible_sets import data_files as cs_files
    from app.config.datasets import get_dataset
    from app.config.exome_results import exome_data_files
    from app.config.expression import expression_data
    from app.config.gene_based_results import gene_based_data_files
    from app.config.ld import ld_panels, panel_file, panel_header
    from app.config.mpra import mpra_data
    from app.config.open_chromatin import open_chromatin_data
    from app.config.summary_stats import data_files as sumstats_files
    from app.config.variant_effect import variant_effect_data

    files: list[TabixCheck] = []

    for df in cs_files:
        cfg = df.get("cs", {})
        if "all_cs_file" in cfg:
            files.append((f"cs:{df['id']}", cfg["all_cs_file"], cs_file_header))
        if "all_cs_qtl_file" in cfg:
            files.append(
                (f"cs_qtl:{df['id']}", cfg["all_cs_qtl_file"], cs_qtl_file_header)
            )

    # one LD file per chromosome per panel, each held to the exact header its panel
    # declares: the service reads statistics by column offset, so a file whose columns
    # differ would serve one statistic under another's name
    for cfg in ld_panels:
        for chrom in cfg["chromosomes"]:
            files.append(
                (f"ld:{cfg['panel']}:{chrom}", panel_file(cfg, chrom), panel_header(cfg))
            )

    unchecked: list[tuple[str, str]] = []

    for df in exome_data_files:
        cfg = df.get("exome", {})
        if "all_exome_file" in cfg:
            unchecked.append((f"exome:{df['id']}", cfg["all_exome_file"]))

    for df in gene_based_data_files:
        cfg = df.get("gene_based", {})
        if "file" in cfg:
            unchecked.append((f"gene_based:{df['id']}", cfg["file"]))
        if "unfiltered_file" in cfg:
            unchecked.append((f"gene_based:{df['id']}:unfiltered", cfg["unfiltered_file"]))
        # a registry-listed code is served as prefix+code+suffix, so each one must be a
        # file; a code spelled differently from its file is unreachable with no error
        entry = get_dataset(df["dataset_id"]) or {}
        if "prefix" in cfg and entry.get("phenotypes"):
            for pheno in entry["phenotypes"]:
                code = pheno["phenotype_code"]
                unchecked.append(
                    (f"gene_based:{df['id']}:{code}", f"{cfg['prefix']}{code}{cfg['suffix']}")
                )

    for c in coloc:
        if "credset_file" in c:
            unchecked.append((f"coloc_credset:{c['name']}", c["credset_file"]))
        if "coloc_file" in c:
            unchecked.append((f"coloc:{c['name']}", c["coloc_file"]))
        if "coloc_gene_file" in c:
            unchecked.append((f"coloc_gene:{c['name']}", c["coloc_gene_file"]))

    # only the fixed single-file sumstats entries; prefix/suffix ones are per-phenotype
    for df in sumstats_files:
        if "file" in df:
            unchecked.append((f"sumstats:{df['id']}", df["file"]))

    for d in expression_data:
        unchecked.append((f"expression:{d['resource']}", d["file"]))

    for d in chromatin_peaks_data:
        unchecked.append((f"chromatin_peaks:{d['resource']}", d["file"]))
        if "file_by_gene" in d:
            unchecked.append(
                (f"chromatin_peaks_by_gene:{d['resource']}", d["file_by_gene"])
            )

    for d in open_chromatin_data:
        unchecked.append((f"open_chromatin:{d['resource']}", d["file"]))

    # variant_effect/mpra config is per-DATASET, not per-resource: the marderstein
    # resource ships two predictor files (chrombpnet, flare), so key on dataset_id
    for d in variant_effect_data:
        unchecked.append((f"variant_effect:{d['dataset_id']}", d["file"]))

    for d in mpra_data:
        unchecked.append((f"mpra:{d['dataset_id']}", d["file"]))

    for source, cfg in common.variant_annotation_sources.items():
        unchecked.append((f"variant_annotation:{source}", cfg["file"]))

    unchecked.append(("rsid_db", common.rsid_db["file"]))

    files.extend((label, path, None) for label, path in unchecked)

    seen: set[str] = set()
    deduped: list[TabixCheck] = []
    for label, path, expected in files:
        if path not in seen:
            seen.add(path)
            deduped.append((label, path, expected))
    return deduped


def _collect_mapping_files() -> list[tuple[str, str]]:
    """Collect (label, gs_path) for non-tabix mapping files to existence-check.

    Excludes the gene-group CSVs (loaded resiliently by design — may not be uploaded
    yet) and the phenotype-markdown template (a per-request {resource}/{phenocode} path).
    """
    import app.config.common as config
    import app.config.gene_constraint as gene_constraint
    import app.config.gene_summary as gene_summary
    from app.config.gene_disease import gene_disease
    from app.config.genes import genes

    files: list[tuple[str, str]] = [
        ("genes:gene_name_mapping_file", genes["gene_name_mapping_file"]),
        ("genes:hgnc_file", genes["hgnc_file"]),
    ]
    template = genes["gene_position_file_template"]
    for version in genes["gencode_versions"]:
        files.append(
            (f"genes:gencode_v{version}", template.format(version=version))
        )
    for version, path in genes.get("exon_file_by_version", {}).items():
        files.append((f"genes:exons_v{version}", path))

    for key, cfg in gene_disease.items():
        if isinstance(cfg, dict) and "file" in cfg:
            files.append((f"gene_disease:{key}", cfg["file"]))

    if gene_constraint.file is not None:
        files.append(("gene_constraint:file", gene_constraint.file))

    if gene_summary.prefix is not None:
        files.append(("gene_summary:manifest", gene_summary.prefix + gene_summary.MANIFEST_FILE))

    # curated variant sets served by the variant_set router
    for name, cfg in config.variant_set_files.items():
        if isinstance(cfg, dict) and "file" in cfg:
            files.append((f"variant_set:{name}", cfg["file"]))

    return files


def _header_mismatch(actual: list[bytes], expected: list[bytes]) -> str | None:
    """Describe the first way `actual` departs from `expected`, or None if identical.

    Names the position and both column names so the operator can tell a renamed column
    from a shifted one without opening the file.
    """
    for i, (a, e) in enumerate(zip(actual, expected)):
        if a != e:
            return f"column {i + 1} is {a.decode()!r}, expected {e.decode()!r}"
    if len(actual) < len(expected):
        missing = [c.decode() for c in expected[len(actual):]]
        return f"missing trailing column(s) {missing}"
    if len(actual) > len(expected):
        extra = [c.decode() for c in actual[len(expected):]]
        return f"unexpected trailing column(s) {extra}"
    return None


def _check_tabix_header(
    tabix: GCloudTabixBase,
    label: str,
    gs_path: str,
    expected_header: list[bytes] | None = None,
) -> str | None:
    """`tabix -H` one file (with the base class's built-in retry). Error string or None.

    With `expected_header`, the header read back must match it exactly.
    """
    try:
        header = tabix._get_header(gs_path)
    except Exception as e:
        return f"{label}: tabix header failed for {gs_path}: {e}"
    if expected_header is None:
        return None
    mismatch = _header_mismatch(header, expected_header)
    if mismatch:
        return f"{label}: header mismatch in {gs_path}: {mismatch}"
    return None


def _check_exists(label: str, path: str) -> str | None:
    """Check a file exists via fsspec. Error string or None."""
    try:
        fs, _, paths = fsspec.get_fs_token_paths(path)
        if not fs.exists(paths[0]):
            return f"{label}: file does not exist: {path}"
        return None
    except Exception as e:
        return f"{label}: error checking {path}: {e}"


def _check_cell_type_expression_release(tabix: GCloudTabixBase) -> list[str]:
    """Errors for the release the cell-type expression pointer names right now.

    Not part of `_collect_tabix_files`: the files live in a directory the pointer chooses
    at run time, so there is nothing static to list. Both tabix files are held to the exact
    header the service refuses to serve without, and the side tables and manifest must exist. A pointer
    that cannot be read or parsed is only a warning; a release it names that is broken is an error.
    """
    import app.config.cell_type_expression as cfg
    from app.services.data_access_cell_type_expression import (
        parse_pointer,
        release_paths,
    )

    if cfg.release_pointer is None:
        return []
    try:
        with fsspec.open(cfg.release_pointer, "rb") as f:
            pointer = parse_pointer(f.read())
    except Exception as e:
        # not an error: a deployment may start before the first release has been published,
        # and the service answers 503 and keeps polling the pointer until it appears
        logger.warning(
            f"cell_type_expression: release pointer {cfg.release_pointer} unusable, the route "
            f"will answer 503 until it is readable: {e}"
        )
        return []

    paths = release_paths(pointer)
    expected = {
        cfg.SUMMARY_FILE: cfg.summary_columns,
        cfg.PER_DATASET_FILE: cfg.per_dataset_columns,
    }
    errors = [
        _check_tabix_header(
            tabix, f"cell_type_expression:{name}", paths[name], [c.encode() for c in columns]
        )
        for name, columns in expected.items()
    ] + [
        _check_exists(f"cell_type_expression:{name}", paths[name])
        for name in (cfg.MEASURED_GENES_FILE, cfg.DATASETS_FILE, cfg.GROUPS_FILE, cfg.MANIFEST_FILE)
    ]
    return [e for e in errors if e]


def _read_object(path: str, max_bytes: int) -> bytes:
    # one byte past the cap is enough for the caller to refuse the object without holding it
    with fsspec.open(path, "rb") as f:
        return f.read(max_bytes + 1)


def _check_protein_structure_release() -> None:
    """Warn, loudly and naming the failed check, when the protein structure release is unusable.

    Never an error: the feature is optional and a bad structure release must not keep
    results-api from starting. The service refuses the same release when it warms, so the
    feature stays off; this only makes the reason visible before the server starts.
    """
    import asyncio

    import app.config.protein_structure as cfg
    from app.services.protein_structure import ContractCheckFailed, load_release

    if cfg.release_pointer is None:
        return

    async def fetch(path: str, max_bytes: int) -> bytes:
        return await asyncio.to_thread(_read_object, path, max_bytes)

    try:
        release = asyncio.run(load_release(
            cfg.release_pointer, fetch, cfg.served_licences, cfg.served_score_licences
        ))
    except ContractCheckFailed as e:
        logger.warning(
            f"protein_structure: RELEASE REFUSED, check '{e.check}' failed for pointer "
            f"{cfg.release_pointer}; the feature stays off until a release passes: {e}"
        )
        return
    except Exception as e:
        logger.warning(
            f"protein_structure: RELEASE REFUSED, unexpected error reading pointer "
            f"{cfg.release_pointer}; the feature stays off: {e!r}"
        )
        return
    logger.info(f"protein_structure: release {release.name} passes the contract checks")


def verify_all_data_files() -> None:
    """Verify every configured tabix file and mapping file is reachable.

    Runs all checks concurrently, collects every failure, and raises RuntimeError
    listing them if any file is missing, unreadable or carries a header other than
    the one its family expects. Returns normally otherwise.
    """
    tabix_files = _collect_tabix_files()
    mapping_files = _collect_mapping_files()
    logger.info(
        f"Verifying {len(tabix_files)} tabix files and "
        f"{len(mapping_files)} mapping files on startup"
    )

    # one shared instance is enough: _get_header is stateless across files and the
    # aiohttp session stays unused (header access goes through the tabix subprocess)
    tabix = GCloudTabixBase()

    errors: list[str] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=_MAX_WORKERS) as pool:
        futures = [
            pool.submit(_check_tabix_header, tabix, label, path, expected)
            for label, path, expected in tabix_files
        ] + [
            pool.submit(_check_exists, label, path)
            for label, path in mapping_files
        ]
        for future in concurrent.futures.as_completed(futures):
            err = future.result()
            if err:
                errors.append(err)

    errors.extend(_check_cell_type_expression_release(tabix))
    _check_protein_structure_release()

    if errors:
        errors.sort()
        raise RuntimeError(
            f"{len(errors)} configured data file(s) missing, unreadable or "
            "mis-headed:\n  - "
            + "\n  - ".join(errors)
        )

    logger.info("All configured data files verified")
