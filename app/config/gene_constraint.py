"""
gnomAD gene constraint: configuration.

One plain TSV with one row per Ensembl gene (the gene's MANE Select transcript, or its
canonical transcript where it has none), written by genetics-results-munge
`scripts/munge_gene_constraint.py` from the gnomAD constraint table. It is read once at
startup and held in memory, as the gene-disease files are.
"""

from app.config.profile import load_profile_module

_profile = load_profile_module("gene_constraint")
# gs:// (or local) path of the TSV; None where the deployment does not serve constraint, which
# also leaves the route unregistered (`include_gene_constraint` in app/server.py)
file: str | None = _profile.file

# the entry in genetics-results-suite's configs/datasets.yaml that describes the file
DATASET_ID = "gnomad_constraint"

# the endpoint's schema and the file's: every column the munge writes, under the same name and
# in the same order, with the type it is served as. GeneConstraintData casts and selects from
# this dict and the router advertises `output_columns`, so the two cannot disagree
COLUMN_TYPES: dict[str, type] = {
    "gene": str,
    "gene_id": str,
    "transcript": str,
    "mane_select": bool,
    "canonical": bool,
    "lof_obs": int,
    "lof_exp": float,
    "lof_oe": float,
    "lof_oe_ci_lower": float,
    "loeuf": float,
    "loeuf_decile": int,
    "pli": float,
    "mis_obs": int,
    "mis_exp": float,
    "mis_oe": float,
    "mis_z": float,
    "syn_z": float,
    "constraint_flags": str,
}
output_columns = list(COLUMN_TYPES)
