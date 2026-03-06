# paper-fetch

Open-access academic paper retrieval pipeline. Parses a markdown bibliography, queries six free APIs for full text and abstracts, and generates an institutional-access manifest for anything it can't get openly.

## Two-Stage Pipeline

**Stage 1 (automated):** For each paper in your bibliography queue, tries these sources in order:

1. **PMC** — Full XML from PubMed Central (gold standard)
2. **Europe PMC** — Full text via Europe PMC REST API
3. **Unpaywall** — Open-access PDF (extracted to text via pdfplumber/PyMuPDF)
4. **PubMed** — Abstract + metadata fallback
5. **CrossRef** — DOI resolution and metadata
6. **Semantic Scholar** — Abstract and citation data

**Stage 2 (manual):** Generates a manifest of papers requiring institutional access, with EZproxy-prefixed URLs ready to open in your browser.

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Set API credentials (add to your shell profile):

```bash
export NCBI_API_KEY="your-key"        # https://www.ncbi.nlm.nih.gov/account/settings/
export UNPAYWALL_EMAIL="your@email"   # Just your email, no signup needed
```

## Usage

```bash
# Run against your bibliography
python3 retriever.py BIBLIOGRAPHY-WORKING.md --papers-dir ./papers -v

# Use a custom config
python3 retriever.py --config config.yaml

# Skip previously failed papers
python3 retriever.py BIBLIOGRAPHY-WORKING.md --skip-failed
```

## Input Format

A markdown file with a table containing columns for paper number, PMID, title, and status. The parser looks for table rows with `| #num |` format.

## Output Structure

```
papers/
├── paper-001/
│   ├── full_text.txt      # Full text (when available)
│   ├── abstract.txt       # Abstract
│   ├── metadata.json      # DOI, authors, journal, year
│   └── status.json        # Retrieval tier, source, timestamps
├── queue_normalized.json  # Parsed queue with resolved identifiers
├── institutional_manifest.md  # Stage 2 handoff list
└── retrieval_report.md    # Summary statistics
```

## Configuration

Edit `config.yaml` to set defaults:

```yaml
queue_file: ./BIBLIOGRAPHY-WORKING.md
papers_dir: ./papers
ncbi_api_key: ${NCBI_API_KEY}
unpaywall_email: ${UNPAYWALL_EMAIL}
ezproxy_prefix: "https://libproxy.ohsu.edu/login?url="
```

## CLI Options

| Flag | Description | Default |
|------|-------------|---------|
| `queue_file` | Path to markdown bibliography | from config.yaml |
| `--config` | Path to config file | `./config.yaml` |
| `--papers-dir` | Output directory | from config.yaml |
| `--skip-failed` | Don't re-attempt previously failed papers | off |
| `-v, --verbose` | Debug logging | off |
