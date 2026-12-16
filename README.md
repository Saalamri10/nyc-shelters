# Shelter Intake Patterns in a Synthetic NYC Intake Log

DSAN 6000 final project: PySpark cleaning and aggregation, written up as a Quarto Manuscript.

## Reproduce

```bash
conda env create -f environment.yml
conda activate nyc-shelters
export JAVA_HOME="$CONDA_PREFIX/lib/jvm" QUARTO_PYTHON="$CONDA_PREFIX/bin/python"

mkdir -p data/raw
curl -o data/raw/intake_log.csv https://dsan6000-final.s3.amazonaws.com/nyc-shelters/intake_log.csv

python scripts/01_clean.py      # 3.8 GB CSV -> 2 MB Parquet, plus quality checks
python scripts/02_summarize.py  # Parquet -> small CSVs in data/summary/
quarto render                   # HTML and PDF in docs/
```

The CSVs in `data/summary/` are committed, so `quarto render` works without the raw file or Java.

## Slides

`quarto render slides.qmd` builds `slides.pptx` from the charts the report saves in `images/`. Re-rendering overwrites `slides.pptx`, so save hand-edited copies under another name.
