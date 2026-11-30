import logging
import re

import polars as pl

import app.config.gene_constraint as config
from app.core.exceptions import DataException
from app.services.gene_disease_data import _read_tsv

logger = logging.getLogger(__name__)

_POLARS_TYPES = {str: pl.String, int: pl.Int64, float: pl.Float64, bool: pl.Boolean}
# the file's gene ids carry no version suffix, so one on the request is dropped
_ENSG = re.compile(r"^(ENSG\d+)(\.\d+)?$")


def _typed(raw: pl.DataFrame) -> pl.DataFrame:
    """Cast the all-text frame `_read_tsv` returns to the declared column types.

    A column the file lacks, or a value that does not parse as its declared type, raises:
    the alternative is a column of nulls served as if the source had no value.
    """
    casts = []
    for name, kind in config.COLUMN_TYPES.items():
        column = pl.col(name)
        if kind is bool:
            # the munge keeps gnomAD's lowercase true/false; anything else must not become False
            casts.append(column.replace_strict({"true": True, "false": False}, return_dtype=pl.Boolean))
        else:
            casts.append(column.cast(_POLARS_TYPES[kind], strict=True))
    return raw.select(casts)


class GeneConstraintData:
    def __init__(self) -> None:
        if config.file is None:
            # the route is not registered on such a deployment; an empty table keeps the
            # warm-up, which constructs every registered service, from needing a file
            self.data = _typed(pl.DataFrame(schema=dict.fromkeys(config.output_columns, pl.String)))
        else:
            try:
                logger.info(f"Loading gene constraint from {config.file}")
                self.data = _typed(_read_tsv(config.file))
            except Exception as e:
                logger.error(f"Error loading gene constraint data: {e}")
                raise DataException(f"Error loading gene constraint data: {e}")
            logger.info(f"Loaded gene constraint for {len(self.data)} genes")
        # the one column outside `output_columns`; `get` selects it away again
        self._indexed = self.data.with_columns(
            pl.col("gene").str.to_uppercase().alias("_gene_upper")
        )

    def get(self, gene: str) -> pl.DataFrame:
        """Rows for a gene symbol (case-insensitive) or an ENSG id, with or without version.

        One row per Ensembl gene. A symbol can return more than one row: the source gives a
        few symbols to two Ensembl genes each, and nothing here can say which was meant.
        """
        name = gene.strip().upper()
        ensg = _ENSG.match(name)
        if ensg:
            match = pl.col("gene_id") == ensg.group(1)
        else:
            match = pl.col("_gene_upper") == name
        return self._indexed.filter(match).select(config.output_columns)
