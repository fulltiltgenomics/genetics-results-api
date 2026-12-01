"""FinnGen profile: gene-based results data paths.

`file` is the gene-locus-indexed file that /gene_based/{gene} queries across all
traits of the dataset. For genebass and brava that file holds the mlog10p_burden > 4
hits only, so the default answer for a gene stays tens of rows rather than the ~17,000
genebass has for it. `prefix`/`suffix` point at the per-trait copies, which are unfiltered for
every dataset and back /gene_based_results_by_phenotype. `unfiltered_file`, where an
entry has one, is the same gene-locus index over every row of the dataset and is what
/gene_based/{gene} reads when the caller passes min_mlog10p; no entry here has one until
the files are copied to this bucket, so min_mlog10p filters the hits file for genebass
and brava in this profile.
"""

gene_based_data_files = [
    {
        "id": "genebass_gene_based",
        "dataset_id": "genebass_gene_based",
        "resource": "genebass",
        "data_source": "gcloud",
        "example_pheno_or_study": "categorical_41210_both_sexes_S068_",
        "gencode_version": 35,
        "gene_based": {
            "file": "gs://finngen-commons/results_api_data/exome_results/genebass/gene_burden_results.mlog10p_gt4.tsv.gz",
            "prefix": "gs://finngen-commons/results_api_data/exome_results/genebass/gene_burden_per_trait/",
            "suffix": ".tsv.gz",
        },
    },
    {
        "id": "schema1_gene_based",
        "dataset_id": "schema1_gene_based",
        "resource": "schema1",
        "data_source": "gcloud",
        "example_pheno_or_study": "SCZ",
        "gencode_version": 39,
        "gene_based": {
            "file": "gs://finngen-commons/results_api_data/exome_results/schema1/SCHEMA1_gene_results.munged.tsv.gz",
            "prefix": "gs://finngen-commons/results_api_data/exome_results/schema1/gene_burden_per_trait/",
            "suffix": ".tsv.gz",
        },
    },
    {
        "id": "schema_gene_based",
        "dataset_id": "schema_gene_based",
        "resource": "schema2",
        "data_source": "gcloud",
        "example_pheno_or_study": "SCZ",
        "gencode_version": 39,
        "gene_based": {
            "file": "gs://finngen-commons/results_api_data/exome_results/schema/SCHEMA2_gene_results.munged.tsv.gz",
            "prefix": "gs://finngen-commons/results_api_data/exome_results/schema/gene_burden_per_trait/",
            "suffix": ".tsv.gz",
        },
    },
    {
        "id": "bipex_gene_based",
        "dataset_id": "bipex_gene_based",
        "resource": "bipex2",
        "data_source": "gcloud",
        "example_pheno_or_study": "BIP",
        "gencode_version": 39,
        "gene_based": {
            "file": "gs://finngen-commons/results_api_data/exome_results/bipex/BipEx2_gene_results.munged.tsv.gz",
            "prefix": "gs://finngen-commons/results_api_data/exome_results/bipex/gene_burden_per_trait/",
            "suffix": ".tsv.gz",
        },
    },
    {
        "id": "ibd_ibd_gene_based",
        "dataset_id": "ibd_gene_based",
        "resource": "ibd_exome_2026",
        "data_source": "gcloud",
        "example_pheno_or_study": "IBD",
        "gencode_version": 45,
        "gene_based": {
            "file": "gs://finngen-commons/results_api_data/exome_results/ibd/IBD_exome_IBD_gene_results.munged.tsv.gz",
            "prefix": "gs://finngen-commons/results_api_data/exome_results/ibd/gene_burden_per_trait/",
            "suffix": ".tsv.gz",
        },
    },
    {
        "id": "ibd_uc_gene_based",
        "dataset_id": "ibd_gene_based",
        "resource": "ibd_exome_2026",
        "data_source": "gcloud",
        "example_pheno_or_study": "UC",
        "gencode_version": 45,
        "gene_based": {
            "file": "gs://finngen-commons/results_api_data/exome_results/ibd/IBD_exome_UC_gene_results.munged.tsv.gz",
            "prefix": "gs://finngen-commons/results_api_data/exome_results/ibd/gene_burden_per_trait/",
            "suffix": ".tsv.gz",
        },
    },
    {
        "id": "ibd_cd_gene_based",
        "dataset_id": "ibd_gene_based",
        "resource": "ibd_exome_2026",
        "data_source": "gcloud",
        "example_pheno_or_study": "CD",
        "gencode_version": 45,
        "gene_based": {
            "file": "gs://finngen-commons/results_api_data/exome_results/ibd/IBD_exome_CD_gene_results.munged.tsv.gz",
            "prefix": "gs://finngen-commons/results_api_data/exome_results/ibd/gene_burden_per_trait/",
            "suffix": ".tsv.gz",
        },
    },
    {
        "id": "brava_gene_based",
        "dataset_id": "brava_gene_based",
        "resource": "brava",
        "data_source": "gcloud",
        "example_pheno_or_study": "AFib",
        "gencode_version": 39,
        "gene_based": {
            "file": "gs://finngen-commons/results_api_data/exome_results/brava/BRaVa_gene_results.mlog10p_gt4.tsv.gz",
            "prefix": "gs://finngen-commons/results_api_data/exome_results/brava/gene_burden_per_trait/",
            "suffix": ".tsv.gz",
        },
    },
]
