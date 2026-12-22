import concurrent.futures
import logging
from typing import TYPE_CHECKING, Literal

import polars as pl
from rapidfuzz import fuzz, process

from app.config.credible_sets import get_credible_set_resources_and_types
from app.config.summary_stats import get_available_resources_and_types
from app.services.config_util import (
    get_datasets,
    get_resources_with_metadata,
    on_request_resources,
)

if TYPE_CHECKING:
    from app.services.data_access import DataAccess
    from app.services.gene_name_and_position_mapping import GeneNameAndPositionMapping

logger = logging.getLogger(__name__)

# The keys of one search result, in the order `search()` builds them: the indexed item's
# own keys followed by the four ranking keys spliced on at match time
# (`{**item, "match_type": ...}`). Unlike the gene lookups and gene-disease, these dicts
# are assembled while loading a live index, so nothing in the repo can be projected
# through this tuple — it is a DECLARATION, and app/routers/search.py verifies every row
# it returns against it rather than trusting it (genetics-results-suite-8a1).
_RANKING_COLUMNS = ("match_type", "match_score", "rank_score", "matched_key")

PHENOTYPE_RESULT_COLUMNS = (
    "type",
    "code",
    "name",
    "resource",
    "data_type",
    "version",
    "sample_size",
    "n_cases",
    "n_controls",
    "has_summary_stats",
    "has_credible_sets",
    "search_strings",
    *_RANKING_COLUMNS,
)

GENE_RESULT_COLUMNS = (
    "type",
    "hgnc_id",
    "symbol",
    "name",
    "aliases",
    "ensembl_id",
    "chrom",
    "gene_start",
    "gene_end",
    "search_strings",
    *_RANKING_COLUMNS,
)

RESULT_COLUMNS_BY_TYPE = {
    "phenotype": PHENOTYPE_RESULT_COLUMNS,
    "gene": GENE_RESULT_COLUMNS,
}

# (resource, data_type) pairs that have summary statistics available, used to
# annotate phenotype search results with has_summary_stats
_SUMSTATS_PAIRS = set(get_available_resources_and_types())

# (resource, data_type) pairs that have credible sets available, used to annotate phenotype
# search results with has_credible_sets (the annotation search filters on this, the
# phenotype-search-with-sumstats view filters on _SUMSTATS_PAIRS)
_CREDIBLE_SETS_PAIRS = set(get_credible_set_resources_and_types())


class SearchIndex:
    """
    Service for fast in-memory search and autocomplete.
    Indexes phenotypes and genes at startup for fuzzy search.
    """

    def __init__(
        self,
        hgnc_file: str,
        data_access: "DataAccess | None" = None,
        gene_name_mapping: "GeneNameAndPositionMapping | None" = None,
    ):
        self.phenotypes = []
        self.genes = []
        self.search_items = []
        # phenotypes of `on_request` resources (users' own sandbox GWAS runs): indexed, but
        # searched only when the request names their resource, so they never stand next to
        # release phenotypes in a default search
        self.on_request_items = []
        # hgnc_id -> gene record, the single bridge from HGNC ids (used by
        # GeneGroupService) back to symbol/ensembl/coords already loaded here
        self.genes_by_hgnc_id: dict[str, dict] = {}
        # lazily-built exact symbol/alias/prev -> approved symbol index
        # (see _ensure_symbol_index / normalize_symbol)
        self._symbol_index: dict[str, tuple[str, bool]] | None = None
        self._hgnc_file = hgnc_file
        self._data_access = data_access
        self._gene_name_mapping = gene_name_mapping
        self._initialize()

    def _initialize(self):
        """Load all searchable data at startup"""
        logger.info("Initializing search index...")
        self._load_phenotypes()
        self._load_genes()
        logger.info(
            f"Search index initialized: {len(self.phenotypes)} phenotypes, {len(self.genes)} genes"
        )

    def reload_phenotypes(self):
        """Rebuild the phenotype half of the index (a metadata source changed).

        Built into fresh lists and swapped in whole, so a search running on the loop
        meanwhile sees either the old index or the new one, never a half-filled list.
        """
        phenotypes: list = []
        search_items: list = []
        on_request_items: list = []
        self._load_phenotypes(phenotypes, search_items, on_request_items)
        search_items.extend(
            item for item in self.search_items if item["item"]["type"] == "gene"
        )
        self.phenotypes = phenotypes
        self.search_items = search_items
        self.on_request_items = on_request_items
        logger.info(f"Search index phenotypes reloaded: {len(phenotypes)} phenotypes")

    def _load_phenotypes(
        self,
        phenotypes: list | None = None,
        search_items: list | None = None,
        on_request_items: list | None = None,
    ):
        """Load phenotypes from all metadata files into the given lists (the index's own
        by default; reload_phenotypes passes fresh ones to swap in whole)"""
        if phenotypes is None:
            phenotypes = self.phenotypes
        if search_items is None:
            search_items = self.search_items
        if on_request_items is None:
            # setdefault: tests build the index with __new__ and set only the older lists
            on_request_items = self.__dict__.setdefault("on_request_items", [])
        on_request = on_request_resources()

        def _items_for(resource: str) -> list:
            return on_request_items if resource in on_request else search_items
        if self._data_access is None:
            from app.services.data_access import DataAccess
            self._data_access = DataAccess()

        # each resource's harmonized metadata is one or more independent GCS reads;
        # fetch them concurrently, then build the index sequentially (cheap CPU).
        # a failure in any read propagates (fail-loud), as before.
        resources = get_resources_with_metadata()
        with concurrent.futures.ThreadPoolExecutor(
            max_workers=min(8, len(resources)) or 1
        ) as pool:
            harmonized_by_resource = list(
                pool.map(
                    lambda r: self._data_access.get_harmonized_metadata(
                        r, include_data_type=True
                    ),
                    resources,
                )
            )

        for resource, harmonized_dicts in zip(resources, harmonized_by_resource):
            try:
                logger.debug(f"Loading {len(harmonized_dicts)} phenotypes from {resource}")

                for item_dict in harmonized_dicts:
                    code = item_dict.get("phenotype_code")
                    name = item_dict.get("phenotype_string")

                    # handle sample_size which can be int or "NA"
                    n_samples = item_dict.get("n_samples", 0)
                    if isinstance(n_samples, str) and n_samples == "NA":
                        sample_size = 0
                    else:
                        sample_size = n_samples

                    if code and name:
                        n_cases = item_dict.get("n_cases", "NA")
                        n_controls = item_dict.get("n_controls", "NA")
                        data_type = item_dict.get("data_type")

                        phenotype = {
                            "type": "phenotype",
                            "code": code,
                            "name": name,
                            "resource": resource,
                            "data_type": data_type,
                            "version": item_dict.get("version"),
                            "sample_size": sample_size,
                            "n_cases": n_cases,
                            "n_controls": n_controls,
                            "has_summary_stats": (resource, data_type) in _SUMSTATS_PAIRS,
                            # the pair says the resource serves credible sets at all; a
                            # resource that knows per phenotype can still say this one has none
                            "has_credible_sets": (resource, data_type) in _CREDIBLE_SETS_PAIRS
                            and item_dict.get("has_credible_sets") is not False,
                            # store normalized search strings
                            "search_strings": [
                                code.lower(),
                                name.lower(),
                            ],
                        }
                        phenotypes.append(phenotype)
                        # index code and name as SEPARATE search keys (mirrors how genes are
                        # indexed below). matching the query against a combined "{code} {name}"
                        # blob let a long phenotype name dilute the fuzzy score: e.g. WRatio of
                        # "asthma" vs "J10_ASTHMA_EXMORE Asthma (more control exclusions)" is 50,
                        # under the 60 cutoff, so the main asthma endpoint was dropped entirely —
                        # while WRatio vs the name alone is 75. search() dedups by item id, so the
                        # best-scoring field wins.
                        _items_for(resource).append(
                            {"item": phenotype, "search_key": code, "primary": code}
                        )
                        if name.lower() != code.lower():
                            _items_for(resource).append(
                                {"item": phenotype, "search_key": name, "primary": code}
                            )

            except Exception as e:
                logger.error(f"Error loading phenotypes from {resource}: {e}")
                raise e

        # load inline phenotypes from datasets (e.g. external sumstats)
        for dataset_id, entry in get_datasets().items():
            inline_phenos = entry.get("phenotypes")
            if not inline_phenos:
                continue
            resource = entry.get("resource", dataset_id)
            data_type = entry.get("data_type")
            for item_dict in inline_phenos:
                code = item_dict.get("phenotype_code")
                name = item_dict.get("phenotype_string")
                n_samples = item_dict.get("n_samples", 0)
                n_cases = item_dict.get("n_cases", "NA")
                n_controls = item_dict.get("n_controls", "NA")
                if code and name:
                    phenotype = {
                        "type": "phenotype",
                        "code": code,
                        "name": name,
                        "resource": resource,
                        "data_type": data_type,
                        "version": None if entry.get("version") is None else str(entry["version"]),
                        "sample_size": n_samples,
                        "n_cases": n_cases,
                        "n_controls": n_controls,
                        "has_summary_stats": (resource, data_type) in _SUMSTATS_PAIRS,
                        "has_credible_sets": (resource, data_type) in _CREDIBLE_SETS_PAIRS,
                        "search_strings": [code.lower(), name.lower()],
                    }
                    phenotypes.append(phenotype)
                    # separate code/name keys, as above (avoid blob-dilution of the fuzzy score)
                    _items_for(resource).append(
                        {"item": phenotype, "search_key": code, "primary": code}
                    )
                    if name.lower() != code.lower():
                        _items_for(resource).append(
                            {"item": phenotype, "search_key": name, "primary": code}
                        )

    def _load_genes(self):
        """Load genes from HGNC complete set, enriched with coordinates if available"""
        try:
            logger.debug(f"Loading genes from {self._hgnc_file}")

            # read with infer_schema_length=0 to treat all columns as strings
            # to avoid parsing errors with pipe-delimited values
            df = pl.read_csv(self._hgnc_file, separator="\t", infer_schema_length=0)
            logger.debug(f"Loaded {len(df)} genes from HGNC")

            # build coordinates lookup using default gencode version
            coords_lookup: dict[str, tuple[int, int, int]] = {}
            if self._gene_name_mapping is not None:
                try:
                    coords_lookup = self._gene_name_mapping.get_coordinates_lookup()
                except Exception as e:
                    logger.warning(f"Could not load gene coordinates: {e}")

            for row in df.iter_rows(named=True):
                symbol = row.get("symbol")
                name = row.get("name")
                ensembl_id = row.get("ensembl_gene_id")
                hgnc_id = row.get("hgnc_id")

                if not symbol:
                    continue

                # parse aliases and previous symbols
                alias_symbol = row.get("alias_symbol") or ""
                prev_symbol = row.get("prev_symbol") or ""
                aliases = []
                if alias_symbol and alias_symbol != "":
                    aliases.extend(alias_symbol.split("|"))
                if prev_symbol and prev_symbol != "":
                    aliases.extend(prev_symbol.split("|"))

                coords = coords_lookup.get(ensembl_id) if ensembl_id else None
                gene = {
                    "type": "gene",
                    "hgnc_id": hgnc_id or "",
                    "symbol": symbol,
                    "name": name or "",
                    "aliases": aliases,
                    "ensembl_id": ensembl_id or "",
                    "chrom": coords[0] if coords else None,
                    "gene_start": coords[1] if coords else None,
                    "gene_end": coords[2] if coords else None,
                    "search_strings": [symbol.lower()]
                    + [name.lower() if name else ""]
                    + [a.lower() for a in aliases if a]
                    + [ensembl_id.lower() if ensembl_id else ""],
                }
                self.genes.append(gene)
                if hgnc_id:
                    self.genes_by_hgnc_id[hgnc_id] = gene

                # add symbol as primary search key
                self.search_items.append(
                    {
                        "item": gene,
                        "search_key": symbol,
                        "primary": symbol,
                        "is_symbol": True,
                    }
                )

                # add name if different from symbol
                if name and name.lower() != symbol.lower():
                    self.search_items.append(
                        {
                            "item": gene,
                            "search_key": name,
                            "primary": symbol,
                            "is_symbol": False,
                        }
                    )

                # add aliases
                for alias in aliases:
                    if alias and alias.lower() != symbol.lower():
                        self.search_items.append(
                            {
                                "item": gene,
                                "search_key": alias,
                                "primary": symbol,
                                "is_symbol": False,
                            }
                        )

                # add Ensembl ID as searchable
                if ensembl_id and ensembl_id.lower() != symbol.lower():
                    self.search_items.append(
                        {
                            "item": gene,
                            "search_key": ensembl_id,
                            "primary": symbol,
                            "is_symbol": False,  # Ensembl ID is not the official symbol
                        }
                    )

        except Exception as e:
            logger.error(f"Error loading genes: {e}")
            raise e

    def get_gene_by_hgnc_id(self, hgnc_id: str) -> dict | None:
        """Look up a loaded gene record (symbol/ensembl/coords) by HGNC id.

        Tolerant of both the prefixed 'HGNC:3023' form (used by the HGNC
        complete set this index is built from) and the bare numeric '3023' form
        used by the HGNC gene-group files, so callers passing either resolve.
        """
        if hgnc_id is None:
            return None
        gene = self.genes_by_hgnc_id.get(hgnc_id)
        if gene is None and not str(hgnc_id).upper().startswith("HGNC:") and str(hgnc_id).strip().isdigit():
            gene = self.genes_by_hgnc_id.get(f"HGNC:{str(hgnc_id).strip()}")
        return gene

    def _ensure_symbol_index(self) -> dict[str, tuple[str, bool]]:
        """
        Build (once) a case-insensitive EXACT-match index from any gene
        symbol/alias/previous-symbol string to its approved HGNC symbol.

        Built from self.genes (loaded in _load_genes), whose `symbol` is the
        approved HGNC symbol and whose `aliases` is the merged
        alias_symbol + prev_symbol list. The free-text gene `name` and the
        ensembl id are deliberately NOT indexed here -- normalization accepts
        only symbols/aliases/previous symbols. The map value is
        (approved_symbol, is_symbol); an approved symbol wins over an alias
        when both collide on the same key.
        """
        if self._symbol_index is not None:
            return self._symbol_index

        index: dict[str, tuple[str, bool]] = {}
        for gene in self.genes:
            symbol = gene["symbol"]
            for alias in gene.get("aliases", []):
                if not alias:
                    continue
                key = alias.lower()
                if key not in index:
                    index[key] = (symbol, False)
            # approved symbol indexed last so it overrides any alias collision
            index[symbol.lower()] = (symbol, True)

        self._symbol_index = index
        return index

    def normalize_symbol(self, symbol: str) -> tuple[str, str] | None:
        """
        Resolve an input gene symbol/alias/previous symbol to its current
        approved HGNC symbol via EXACT case-insensitive lookup (no fuzzy
        matching, so no ranked false positives).

        Returns (approved_symbol, matched_on) where matched_on is 'approved'
        when the input is already an approved symbol, else 'alias_or_previous'
        (the HGNC load merges alias_symbol and prev_symbol without retaining
        which list a match came from). Returns None if the input is unknown.
        """
        if not symbol or not symbol.strip():
            return None
        hit = self._ensure_symbol_index().get(symbol.strip().lower())
        if hit is None:
            return None
        approved, is_symbol = hit
        return approved, "approved" if is_symbol else "alias_or_previous"

    def search(
        self,
        query: str,
        limit: int = 10,
        types: list[Literal["phenotypes", "genes"]] | None = None,
        gencode_version: int | None = None,
        resources: list[str] | None = None,
    ) -> list[dict]:
        """
        Search for phenotypes and genes with fuzzy matching.

        Args:
            query: Search query string
            limit: Maximum number of results to return
            types: Filter by types (None = both)
            gencode_version: Optional gencode version for gene coordinates.
                When provided and different from default, re-looks up coordinates.
            resources: Restrict phenotype results to these resources. Naming an
                `on_request` resource is the only way its phenotypes are searched at all.

        Returns:
            List of matching items with scores and match types
        """
        if not query or len(query.strip()) == 0:
            return []

        query = query.strip()

        if resources:
            wanted = set(resources)
            candidates = [
                item
                for item in self.search_items
                if item["item"]["type"] != "phenotype" or item["item"].get("resource") in wanted
            ] + [
                item for item in self.on_request_items if item["item"].get("resource") in wanted
            ]
        else:
            candidates = self.search_items

        # filter search items by type
        if types:
            filtered_items = []
            for search_item in candidates:
                item_type = search_item["item"]["type"]
                if (item_type == "phenotype" and "phenotypes" in types) or (
                    item_type == "gene" and "genes" in types
                ):
                    filtered_items.append(search_item)
        else:
            filtered_items = candidates

        if not filtered_items:
            return []

        # use rapidfuzz for fuzzy matching
        # WRatio gives best results for partial matches and different lengths
        matches = process.extract(
            query,
            [item["search_key"] for item in filtered_items],
            scorer=fuzz.WRatio,
            # WRatio compares raw characters: without this "pcsk9" scores 0 against "PCSK9"
            # and is cut before the case-insensitive re-ranking below ever sees it
            processor=str.lower,
            limit=limit * 3,  # get more candidates for re-ranking
            score_cutoff=60,  # minimum similarity threshold
        )

        # re-rank matches based on our criteria
        ranked_results = []
        seen_items = set()  # deduplicate items matched via different keys

        for match_text, score, match_idx in matches:
            search_item = filtered_items[match_idx]
            item = search_item["item"]
            item_id = id(item)

            # deduplicate
            if item_id in seen_items:
                continue
            seen_items.add(item_id)

            # determine match type
            query_lower = query.lower()
            search_key_lower = search_item["search_key"].lower()

            if query_lower == search_key_lower:
                match_type = "exact"
                rank_score = 1000 + score
            elif search_key_lower.startswith(query_lower):
                match_type = "prefix"
                rank_score = 900 + score
            elif query_lower in search_key_lower:
                match_type = "contains"
                rank_score = 800 + score
            else:
                match_type = "fuzzy"
                rank_score = score

            # boost genes if matched on symbol vs alias
            if item["type"] == "gene" and search_item.get("is_symbol", False):
                rank_score += 100

            # boost phenotypes by sample size (normalized)
            if item["type"] == "phenotype":
                sample_size = item.get("sample_size", 0)
                # add up to 50 points based on log of sample size
                # handle both int and potential "NA" string
                if isinstance(sample_size, int) and sample_size > 0:
                    import math

                    rank_score += min(50, math.log10(sample_size) * 10)

            result = {
                **item,
                "match_type": match_type,
                "match_score": score,
                "rank_score": rank_score,
                "matched_key": search_item["search_key"],
            }
            ranked_results.append(result)

        # sort by rank_score (desc), then alphabetically by primary key
        ranked_results.sort(
            key=lambda x: (-x["rank_score"], x.get("code") or x.get("symbol", ""))
        )

        # return top N results
        results = ranked_results[:limit]

        # override gene coordinates if a non-default gencode version is requested
        if gencode_version is not None and self._gene_name_mapping is not None:
            try:
                alt_coords = self._gene_name_mapping.get_coordinates_lookup(gencode_version)
                for result in results:
                    if result["type"] == "gene" and result.get("ensembl_id"):
                        coords = alt_coords.get(result["ensembl_id"])
                        result["chrom"] = coords[0] if coords else None
                        result["gene_start"] = coords[1] if coords else None
                        result["gene_end"] = coords[2] if coords else None
            except Exception as e:
                logger.warning(f"Could not load coordinates for gencode {gencode_version}: {e}")

        return results
