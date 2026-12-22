"""
Service for harmonizing phenotype metadata across different resources.

Provides a unified schema for the per-resource metadata shapes; the `metadata_harmonizer`
of a dataset's registry entry selects which one reads its file.
"""

import logging
from dataclasses import asdict, dataclass
from typing import Any, Literal

logger = logging.getLogger(__name__)


@dataclass
class HarmonizedMetadata:
    """Unified metadata schema across all resources."""

    phenotype_code: str
    phenotype_string: str
    n_samples: int | str  # int or "NA"
    n_cases: int | str  # int or "NA"
    n_controls: int | str  # int or "NA"
    trait_type: Literal["binary", "quantitative"]
    author: str
    date: str  # ISO 8601 format (YYYY-MM-DD)
    resource: str
    version: str
    # multi-cohort meta-analyses only; omitted from to_dict when unset so every other
    # resource keeps its exact row shape
    contributing_cohorts: list[str] | None = None
    cohort_families: list[str] | None = None
    n_by_cohort: dict[str, Any] | None = None
    # set only where a resource's products exist per phenotype rather than per
    # (resource, data_type): a custom GWAS run was fine-mapped or HLA-tested, or it was not
    has_credible_sets: bool | None = None
    has_hla: bool | None = None

    def to_dict(self):
        """Convert to dictionary."""
        d = asdict(self)
        for key in _OPTIONAL_FIELDS:
            if d[key] is None:
                del d[key]
        return d


_OPTIONAL_FIELDS = (
    "contributing_cohorts",
    "cohort_families",
    "n_by_cohort",
    "has_credible_sets",
    "has_hla",
)


class MetadataHarmonizer:
    """Harmonizes metadata from different resources into a unified format."""

    def harmonize_metadata(
        self, resource: str, raw_metadata: list[dict], config: dict
    ) -> list[HarmonizedMetadata]:
        """
        Harmonize metadata from a specific resource.

        Args:
            resource: Resource identifier
            raw_metadata: Raw metadata from the resource
            config: Data file configuration with metadata settings

        Returns:
            List of harmonized metadata objects
        """
        if not raw_metadata:
            return []

        # get harmonization config
        harm_config = config.get("metadata", {})
        harm_type = harm_config.get("type", resource)

        # route to appropriate harmonizer based on type
        if harm_type == "finngen_r13":
            return self._harmonize_finngen_r13(raw_metadata, harm_config)
        elif harm_type == "finngen_kanta":
            return self._harmonize_finngen_kanta(raw_metadata, harm_config)
        elif harm_type == "finngen_drugs":
            return self._harmonize_finngen_drugs(raw_metadata, harm_config)
        elif harm_type == "quantitative_pheweb":
            return self._harmonize_quantitative_pheweb(raw_metadata, harm_config)
        elif harm_type == "pheweb":
            return self._harmonize_pheweb(raw_metadata, harm_config)
        elif harm_type == "finngen_meta":
            return self._harmonize_finngen_meta(raw_metadata, harm_config)
        elif harm_type == "eqtl_catalogue":
            return self._harmonize_eqtl_catalogue(raw_metadata, harm_config)
        elif harm_type == "open_targets":
            return self._harmonize_open_targets(raw_metadata, harm_config)
        elif harm_type == "open_targets_qtl":
            return self._harmonize_open_targets_qtl(raw_metadata, harm_config)
        elif harm_type == "genebass":
            return self._harmonize_genebass(raw_metadata, harm_config)
        elif harm_type == "custom_gwas":
            return self._harmonize_custom_gwas(raw_metadata, harm_config)
        else:
            logger.warning(f"Unknown harmonization type: {harm_type}")
            return []

    def _harmonize_finngen_r13(
        self, raw_metadata: list[dict], config: dict
    ) -> list[HarmonizedMetadata]:
        """Harmonize FinnGen R13 GWAS metadata."""
        harmonized = []

        author = config.get("author", "FinnGen Consortium")
        pub_date = config.get("publication_date", "2025-09-01")
        version = config.get("version_label", "R13")

        for item in raw_metadata:
            try:
                num_cases = item.get("num_cases", 0)
                num_controls = item.get("num_controls", 0)

                harmonized.append(
                    HarmonizedMetadata(
                        phenotype_code=item.get("phenocode", ""),
                        # core FinnGen pheweb metadata uses `phenostring`; the meta-analysis
                        # files (ukbb / mvp_ukbb) carry the trait name under `name` instead.
                        # fall back so meta-analysis phenotypes get a non-empty name (an empty
                        # name drops them from the search index entirely).
                        phenotype_string=item.get("phenostring")
                        or item.get("name", ""),
                        n_samples=num_cases + num_controls,
                        n_cases=num_cases,
                        n_controls=num_controls,
                        trait_type="binary",
                        author=author,
                        date=pub_date,
                        resource="finngen",
                        version=version,
                    )
                )
            except Exception as e:
                logger.error(f"Error harmonizing FinnGen R13 item: {e}")
                continue

        return harmonized

    def _harmonize_finngen_kanta(
        self, raw_metadata: list[dict], config: dict
    ) -> list[HarmonizedMetadata]:
        """Harmonize FinnGen Kanta lab test metadata (finngen_kanta_pheno JSON)."""
        harmonized = []

        author = config.get("author", "FinnGen Consortium")
        pub_date = config.get("publication_date", "2025-03-01")
        version = config.get("version_label", "kanta")

        for item in raw_metadata:
            try:
                # category is "Quantitative"/"Binary" (with optional ", derived" suffix)
                category = item.get("category", "Quantitative")

                def safe_int(value, default=0):
                    if value in ("NA", "", None):
                        return default
                    try:
                        return int(value)
                    except (ValueError, TypeError):
                        return default

                n_total = safe_int(item.get("num_total"))
                n_cases = safe_int(item.get("num_cases"))
                n_controls = safe_int(item.get("num_controls"))

                # determine trait type
                trait_type = (
                    "quantitative" if category.startswith("Quantitative") else "binary"
                )

                harmonized.append(
                    HarmonizedMetadata(
                        phenotype_code=item.get("phenocode", ""),
                        phenotype_string=item.get("phenostring", ""),
                        n_samples=n_total,
                        n_cases=n_cases,
                        n_controls=n_controls,
                        trait_type=trait_type,
                        author=author,
                        date=pub_date,
                        resource="finngen",
                        version=version,
                    )
                )
            except Exception as e:
                logger.error(f"Error harmonizing FinnGen Kanta item: {e}")
                continue

        return harmonized

    def _harmonize_finngen_drugs(
        self, raw_metadata: list[dict], config: dict
    ) -> list[HarmonizedMetadata]:
        """Harmonize FinnGen drugs metadata (quantitative, no sample sizes)."""
        harmonized = []

        author = config.get("author", "FinnGen Consortium")
        pub_date = config.get("publication_date", "2024-01-01")
        version = config.get("version_label", "R12")

        for item in raw_metadata:
            try:
                harmonized.append(
                    HarmonizedMetadata(
                        phenotype_code=item.get("phenocode", ""),
                        phenotype_string=item.get("phenostring", ""),
                        n_samples="NA",
                        n_cases="NA",
                        n_controls="NA",
                        trait_type="quantitative",
                        author=author,
                        date=pub_date,
                        resource="finngen",
                        version=version,
                    )
                )
            except Exception as e:
                logger.error(f"Error harmonizing FinnGen drugs item: {e}")
                continue

        return harmonized

    def _harmonize_quantitative_pheweb(
        self, raw_metadata: list[dict], config: dict
    ) -> list[HarmonizedMetadata]:
        """Harmonize a pheweb-shaped JSON of purely quantitative traits.

        Named for the file shape rather than a source, because unlike the three above it is
        not FinnGen-specific: it takes `resource`, `author` and `version_label` from the
        registry entry instead of hardcoding them. `num_samples` is per phenotype -- the
        finngen_r13 harmonizer can only reach a sample size through `num_cases`, which for a
        quantitative trait would put the whole cohort in a case count.
        """
        harmonized = []

        author = config.get("author", "")
        pub_date = config.get("publication_date", "")
        version = config.get("version_label", "")
        resource = config.get("resource", "")

        for item in raw_metadata:
            try:
                n_samples = item.get("num_samples")
                harmonized.append(
                    HarmonizedMetadata(
                        phenotype_code=item.get("phenocode", ""),
                        phenotype_string=item.get("phenostring", ""),
                        n_samples="NA" if n_samples in ("NA", "", None) else int(n_samples),
                        n_cases="NA",
                        n_controls="NA",
                        trait_type="quantitative",
                        author=author,
                        date=pub_date,
                        resource=resource,
                        version=version,
                    )
                )
            except Exception as e:
                logger.error(f"Error harmonizing quantitative pheweb item: {e}")
                continue

        return harmonized

    def _harmonize_pheweb(
        self, raw_metadata: list[dict], config: dict
    ) -> list[HarmonizedMetadata]:
        """Harmonize a pheweb-shaped JSON holding binary and quantitative traits together.

        Trait type comes from which sample-size keys an item carries, not from `category`:
        in BRaVa's file `category` is the sex stratum (Both/Female), so the
        `category.startswith("Quantitative")` rule the FinnGen Kanta harmonizer uses would
        call every trait binary here. `phenocode` is kept verbatim, strata suffix included
        ('AFib|EUR'), because that is also how the per-trait result files are named.
        """
        harmonized = []

        author = config.get("author", "")
        pub_date = config.get("publication_date", "")
        version = config.get("version_label", "")
        resource = config.get("resource", "")

        def safe_int_or_na(value):
            if value in ("NA", "", None):
                return "NA"
            try:
                return int(value)
            except (ValueError, TypeError):
                return "NA"

        for item in raw_metadata:
            try:
                n_cases = safe_int_or_na(item.get("num_cases"))
                n_controls = safe_int_or_na(item.get("num_controls"))
                n_samples = safe_int_or_na(item.get("num_samples"))
                if n_samples == "NA" and n_cases != "NA" and n_controls != "NA":
                    n_samples = n_cases + n_controls

                # keyed on presence, not on successful parsing, so an unparseable count
                # stays binary instead of silently reclassifying to quantitative
                trait_type = (
                    "binary" if ("num_cases" in item or "num_controls" in item) else "quantitative"
                )

                harmonized.append(
                    HarmonizedMetadata(
                        phenotype_code=item.get("phenocode", ""),
                        phenotype_string=item.get("phenostring", ""),
                        n_samples=n_samples,
                        n_cases=n_cases,
                        n_controls=n_controls,
                        trait_type=trait_type,
                        author=author,
                        date=pub_date,
                        resource=resource,
                        version=version,
                    )
                )
            except Exception as e:
                logger.error(f"Error harmonizing pheweb item: {e}")
                continue

        return harmonized

    def _harmonize_finngen_meta(
        self, raw_metadata: list[dict], config: dict
    ) -> list[HarmonizedMetadata]:
        """Harmonize a FinnGen multi-cohort meta-analysis file (FinnGen + MVP + UKBB + AoU).

        The trait name is under `name`. A quantitative trait carries `num_cases` (its whole
        sample) and no `num_controls`, so only `num_controls` marks a trait binary; deciding
        on `num_cases` as `_harmonize_pheweb` does would call every lab value binary. Which
        cohorts contributed varies per phenotype, so the file's per-phenotype
        `contributing_cohorts`, `cohort_families` and `n_by_cohort` are passed through.
        """
        harmonized = []

        author = config.get("author", "")
        pub_date = config.get("publication_date", "")
        version = config.get("version_label", "")
        resource = config.get("resource", "")

        def safe_int_or_na(value):
            if value in ("NA", "", None):
                return "NA"
            try:
                return int(value)
            except (ValueError, TypeError):
                return "NA"

        for item in raw_metadata:
            try:
                n_cases = safe_int_or_na(item.get("num_cases"))
                n_controls = safe_int_or_na(item.get("num_controls"))
                binary = "num_controls" in item
                if binary:
                    n_samples = (
                        n_cases + n_controls if "NA" not in (n_cases, n_controls) else "NA"
                    )
                else:
                    n_samples = n_cases

                harmonized.append(
                    HarmonizedMetadata(
                        phenotype_code=item.get("phenocode", ""),
                        phenotype_string=item.get("name") or item.get("phenostring", ""),
                        n_samples=n_samples,
                        n_cases=n_cases,
                        n_controls=n_controls,
                        trait_type="binary" if binary else "quantitative",
                        author=author,
                        date=pub_date,
                        resource=resource,
                        version=version,
                        contributing_cohorts=list(item.get("contributing_cohorts") or []),
                        cohort_families=list(item.get("cohort_families") or []),
                        n_by_cohort=dict(item.get("n_by_cohort") or {}),
                    )
                )
            except Exception as e:
                logger.error(f"Error harmonizing FinnGen meta item: {e}")
                continue

        return harmonized

    def _harmonize_custom_gwas(
        self, raw_metadata: list[dict], config: dict
    ) -> list[HarmonizedMetadata]:
        """Harmonize the rows a custom GWAS catalog builds from each run's metadata.json.

        Trait type comes from the pipeline's `pheno_coding` (`binary`, or `continuous` /
        `quantitative` for a quantitative trait, which REGENIE records with every sample
        as a case and no controls). A run whose metadata could not be read keeps "NA"
        sizes rather than 0, since 0 would read as a measured count. `date` is the day
        the run was written, falling back to the config's `publication_date`.
        """
        harmonized = []
        author = config.get("author", "")
        pub_date = config.get("publication_date", "")
        version = config.get("version_label", "")
        resource = config.get("resource", "")

        for item in raw_metadata:
            coding = (item.get("pheno_coding") or "").lower()
            trait_type = "binary" if coding == "binary" else "quantitative"
            n_cases = item.get("num_cases")
            n_controls = item.get("num_controls")
            if not isinstance(n_cases, int):
                n_cases = "NA"
            if not isinstance(n_controls, int):
                n_controls = "NA"
            if trait_type == "quantitative":
                n_samples = n_cases
                n_controls = 0 if n_cases != "NA" else "NA"
            elif n_cases != "NA" and n_controls != "NA":
                n_samples = n_cases + n_controls
            else:
                n_samples = "NA"
            harmonized.append(
                HarmonizedMetadata(
                    phenotype_code=item.get("phenocode", ""),
                    phenotype_string=item.get("phenostring") or item.get("phenocode", ""),
                    n_samples=n_samples,
                    n_cases=n_cases,
                    n_controls=n_controls,
                    trait_type=trait_type,
                    author=author,
                    date=item.get("date") or pub_date,
                    resource=resource,
                    version=version,
                    has_credible_sets=item.get("has_credible_sets"),
                    has_hla=item.get("has_hla"),
                )
            )
        return harmonized

    def _harmonize_eqtl_catalogue(
        self, raw_metadata: list[dict], config: dict
    ) -> list[HarmonizedMetadata]:
        """Harmonize eQTL Catalogue metadata."""
        harmonized = []

        pub_date = config.get("publication_date", "2020-01-01")
        version = config.get("version_label", "R8_pre")

        for item in raw_metadata:
            try:
                # construct descriptive phenotype string
                sample_group = item.get("sample_group", "")
                tissue_label = item.get("tissue_label", "")
                condition_label = item.get("condition_label", "")

                # combine into meaningful description
                parts = [p for p in [sample_group, tissue_label, condition_label] if p]
                phenotype_string = " - ".join(parts) if parts else sample_group

                # eQTL studies use study_label as author
                author = item.get("study_label", "eQTL Catalogue")

                # get sample size, use "NA" if not available
                sample_size_str = item.get("sample_size", "")
                try:
                    n_samples = int(sample_size_str) if sample_size_str else "NA"
                except (ValueError, TypeError):
                    n_samples = "NA"

                harmonized.append(
                    HarmonizedMetadata(
                        phenotype_code=item.get("dataset_id", ""),
                        phenotype_string=phenotype_string,
                        n_samples=n_samples,
                        n_cases="NA",  # QTL data doesn't have cases/controls
                        n_controls="NA",
                        trait_type="quantitative",
                        author=author,
                        date=pub_date,
                        resource="eqtl_catalogue",
                        version=version,
                    )
                )
            except Exception as e:
                logger.error(f"Error harmonizing eQTL Catalogue item: {e}")
                continue

        return harmonized

    def _harmonize_open_targets(
        self, raw_metadata: list[dict], config: dict
    ) -> list[HarmonizedMetadata]:
        """Harmonize Open Targets metadata."""
        harmonized = []

        default_pub_date = config.get("publication_date", "unknown")
        version = config.get("version_label", "unknown")

        for item in raw_metadata:
            try:
                # helper to convert to int or "NA"
                def safe_int_or_na(value):
                    if value in (None, "", "NA"):
                        return "NA"
                    try:
                        val = int(value)
                        return val if val > 0 else "NA"
                    except (ValueError, TypeError):
                        return "NA"

                n_samples = safe_int_or_na(item.get("nSamples"))
                n_cases = safe_int_or_na(item.get("nCases"))
                n_controls = safe_int_or_na(item.get("nControls"))

                # determine trait type based on presence of cases
                trait_type = "binary" if (n_cases != "NA" and n_cases > 0) else "quantitative"

                # use publication date if available, otherwise use default
                pub_date = item.get("publicationDate", "")
                if not pub_date or pub_date == "":
                    pub_date = default_pub_date

                # use first author or default
                author = item.get("publicationFirstAuthor", "Open Targets")

                harmonized.append(
                    HarmonizedMetadata(
                        phenotype_code=item.get("studyId", ""),
                        phenotype_string=item.get("traitFromSource", ""),
                        n_samples=n_samples,
                        n_cases=n_cases,
                        n_controls=n_controls,
                        trait_type=trait_type,
                        author=author,
                        date=pub_date,
                        resource="open_targets",
                        version=version,
                    )
                )
            except Exception as e:
                logger.error(f"Error harmonizing Open Targets item: {e}")
                continue

        return harmonized

    def _harmonize_open_targets_qtl(
        self, raw_metadata: list[dict], config: dict
    ) -> list[HarmonizedMetadata]:
        """Open Targets QTL sub-studies, as genetics-results-munge's
        create_open_targets_qtl_files.py writes them: one row per results file
        (substudy, cell_type, data_type, n_samples)."""
        harmonized = []
        for item in raw_metadata:
            try:
                n_samples = int(item.get("n_samples") or "")
            except ValueError:
                n_samples = "NA"
            harmonized.append(
                HarmonizedMetadata(
                    phenotype_code=item.get("substudy", ""),
                    phenotype_string=item.get("cell_type", ""),
                    n_samples=n_samples,
                    n_cases="NA",
                    n_controls="NA",
                    trait_type="quantitative",
                    author=config.get("author") or "Open Targets",
                    date=config.get("publication_date", "unknown"),
                    resource=config.get("resource") or "open_targets",
                    version=config.get("version_label", "unknown"),
                )
            )
        return harmonized

    def _harmonize_genebass(
        self, raw_metadata: list[dict], config: dict
    ) -> list[HarmonizedMetadata]:
        """Harmonize GeneBass metadata."""
        harmonized = []

        author = config.get("author", "GeneBass")
        pub_date = config.get("publication_date", "2022-01-01")
        version = config.get("version_label", "500k")

        for item in raw_metadata:
            try:
                def safe_int_or_na(value):
                    if value in ("NA", None, ""):
                        return "NA"
                    try:
                        val = int(value)
                        return val if val > 0 else "NA"
                    except (ValueError, TypeError):
                        return "NA"

                n_cases = safe_int_or_na(item.get("n_cases"))
                n_controls = safe_int_or_na(item.get("n_controls"))
                n_cases_defined = safe_int_or_na(item.get("n_cases_defined"))

                # use n_cases_defined if available, otherwise try to sum cases+controls
                if n_cases_defined != "NA":
                    n_samples = n_cases_defined
                elif n_cases != "NA" and n_controls != "NA":
                    n_samples = n_cases + n_controls
                else:
                    n_samples = "NA"

                # determine trait type from trait_type column
                raw_trait_type = item.get("trait_type", "")
                trait_type = "quantitative" if raw_trait_type in ("continuous", "quantitative") else "binary"

                # construct phenotype_code as: trait_type_phenocode_pheno_sex_coding_modifier
                phenotype_code = "_".join([
                    str(item.get("trait_type", "")),
                    str(item.get("phenocode", "")),
                    str(item.get("pheno_sex", "")),
                    str(item.get("coding", "")),
                    str(item.get("modifier", "")),
                ])

                # use description column for human-readable name
                # include coding_description if available, fall back to phenocode if no description
                description = item.get("description", "")
                coding_description = item.get("coding_description", "")
                if not description or description == "NA":
                    phenotype_string = str(item.get("phenocode", ""))
                elif coding_description and coding_description != "NA":
                    phenotype_string = f"{description}: {coding_description}"
                else:
                    phenotype_string = description

                harmonized.append(
                    HarmonizedMetadata(
                        phenotype_code=phenotype_code,
                        phenotype_string=phenotype_string,
                        n_samples=n_samples,
                        n_cases=n_cases,
                        n_controls=n_controls,
                        trait_type=trait_type,
                        author=author,
                        date=pub_date,
                        resource="genebass",
                        version=version,
                    )
                )
            except Exception as e:
                logger.error(f"Error harmonizing GeneBass item: {e}")
                continue

        return harmonized
