#!/usr/bin/env python3
"""
retriever.py — Open-access academic paper retrieval pipeline.

Two-stage pipeline:
  Stage 1: Automated open-access retrieval (PMC XML → Europe PMC → Unpaywall PDF
            → PubMed abstract → CrossRef → Semantic Scholar)
  Stage 2: Generates institutional access manifest for manual browser retrieval.

Input:  Markdown file with a bibliography queue table.
Output: Per-paper directories with full text, abstracts, metadata, and status files.
"""

import argparse
import hashlib
import json
import logging
import os
import re
import sys
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests
import yaml

# Optional PDF extraction — graceful fallback
try:
    import pdfplumber
    HAS_PDFPLUMBER = True
except ImportError:
    HAS_PDFPLUMBER = False

try:
    import fitz as pymupdf  # PyMuPDF
    HAS_PYMUPDF = True
except ImportError:
    HAS_PYMUPDF = False

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("retriever")

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

def load_config(config_path: str = "config.yaml") -> dict:
    """Load config.yaml with environment variable interpolation."""
    path = Path(config_path)
    if not path.exists():
        log.warning(f"Config file {config_path} not found, using defaults")
        return default_config()

    text = path.read_text()
    # Interpolate ${VAR_NAME} with environment variables
    def _env_sub(m):
        var = m.group(1)
        return os.environ.get(var, "")
    text = re.sub(r"\$\{(\w+)\}", _env_sub, text)

    cfg = yaml.safe_load(text)
    return {**default_config(), **(cfg or {})}


def default_config() -> dict:
    return {
        "queue_file": "./BIBLIOGRAPHY-WORKING.md",
        "papers_dir": "./papers",
        "ncbi_api_key": os.environ.get("NCBI_API_KEY", ""),
        "unpaywall_email": os.environ.get("UNPAYWALL_EMAIL", ""),
        "ezproxy_prefix": "https://libproxy.ohsu.edu/login?url=",
        "user_agent": "research-retriever/1.0",
        "rate_limits": {
            "ncbi": 10,
            "unpaywall": 2,
            "crossref": 5,
            "semantic_scholar": 1,
            "europmc": 3,
        },
    }

# ---------------------------------------------------------------------------
# Rate limiter (per-source, with jitter)
# ---------------------------------------------------------------------------

class RateLimiter:
    """Simple per-source rate limiter with ±20% jitter."""

    def __init__(self, limits: dict[str, float]):
        self._intervals = {k: 1.0 / v for k, v in limits.items()}
        self._last_call: dict[str, float] = {}

    def wait(self, source: str):
        interval = self._intervals.get(source, 1.0)
        # Add ±20% jitter
        import random
        jitter = interval * random.uniform(-0.2, 0.2)
        target = interval + jitter

        last = self._last_call.get(source, 0)
        elapsed = time.monotonic() - last
        if elapsed < target:
            time.sleep(target - elapsed)
        self._last_call[source] = time.monotonic()

# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------

def _session(user_agent: str) -> requests.Session:
    s = requests.Session()
    s.headers["User-Agent"] = user_agent
    return s


def fetch_with_retry(
    session: requests.Session,
    url: str,
    params: dict | None = None,
    method: str = "GET",
    max_retries: int = 3,
    data: dict | None = None,
) -> requests.Response | None:
    """Fetch URL with exponential backoff. Returns None on permanent failure."""
    delays = [1, 2, 4]
    for attempt in range(max_retries + 1):
        try:
            if method == "POST":
                resp = session.post(url, params=params, data=data, timeout=30)
            else:
                resp = session.get(url, params=params, timeout=30)

            if resp.status_code == 200:
                return resp
            if resp.status_code in (403, 402):
                log.debug(f"  Paywall/forbidden ({resp.status_code}) for {url}")
                return resp  # Caller checks status
            if resp.status_code == 404:
                return resp  # Not found — caller handles
            if resp.status_code == 429:
                wait = delays[min(attempt, len(delays) - 1)] * 2
                log.warning(f"  Rate limited, waiting {wait}s...")
                time.sleep(wait)
                continue
            # Other errors
            if attempt < max_retries:
                time.sleep(delays[min(attempt, len(delays) - 1)])
                continue
            return resp
        except requests.RequestException as e:
            if attempt < max_retries:
                time.sleep(delays[min(attempt, len(delays) - 1)])
            else:
                log.warning(f"  Network error after {max_retries} retries: {e}")
                return None
    return None

# ---------------------------------------------------------------------------
# Queue parser
# ---------------------------------------------------------------------------

# Matches a markdown table row: | # | Status | PMC/DOI | Short Title | Act | Source |
TABLE_ROW_RE = re.compile(
    r"^\|\s*(\d+)\s*\|\s*\[(.?)\]\s*\|\s*(.+?)\s*\|\s*(.+?)\s*\|\s*(.+?)\s*\|\s*(.+?)\s*\|",
)

def parse_queue(queue_path: str) -> list[dict]:
    """Parse the markdown bibliography queue table. Returns unprocessed entries."""
    path = Path(queue_path)
    if not path.exists():
        log.error(f"Queue file not found: {queue_path}")
        sys.exit(1)

    text = path.read_text()
    papers = []

    for line in text.splitlines():
        m = TABLE_ROW_RE.match(line)
        if not m:
            continue

        num, status, identifier, title, act, source = (g.strip() for g in m.groups())

        # Skip header separator rows
        if set(num) <= {"-"}:
            continue

        # Only process unprocessed entries
        if status not in ("", " "):
            log.debug(f"  Skipping #{num} (status: [{status}])")
            continue

        # Determine identifier type
        identifier_clean = identifier.strip('"').strip()
        pmcid = None
        doi = None

        # Flag for journal-only references that need title-based DOI lookup
        needs_title_lookup = False
        pmid = None

        if identifier_clean.upper().startswith("PMC"):
            # PMC 11419335 or PMC11419335
            pmc_num = re.sub(r"[^0-9]", "", identifier_clean)
            pmc_int = int(pmc_num) if pmc_num else 0
            # PMC IDs are currently in the ~12M range; if > 20M, likely a PMID
            if pmc_int > 20_000_000:
                log.warning(
                    f"  #{num}: PMC {pmc_num} looks like a PMID (> 20M), "
                    f"treating as PMID instead"
                )
                pmid = pmc_num
            else:
                pmcid = f"PMC{pmc_num}"
        elif identifier_clean.lower().startswith("doi:"):
            doi = identifier_clean[4:].strip()
        elif "/" in identifier_clean and not identifier_clean.startswith("http"):
            # Bare DOI like 10.1007/s11606-025-10149-w
            doi = identifier_clean
        elif identifier_clean.startswith("http"):
            # URL — try to extract DOI
            doi_match = re.search(r"10\.\d{4,}/[^\s]+", identifier_clean)
            if doi_match:
                doi = doi_match.group()
        else:
            # Journal reference like "NEJM AI 2025" — no structured ID
            needs_title_lookup = True

        title_clean = title.strip('"').strip()

        papers.append({
            "num": int(num),
            "id": sanitize_id(pmcid or doi or title_clean),
            "pmcid": pmcid,
            "doi": doi,
            "pmid": pmid,
            "title": title_clean,
            "act": act,
            "source": source,
            "identifier_raw": identifier_clean,
            "needs_title_lookup": needs_title_lookup,
            "status": "unprocessed",
        })

    log.info(f"Parsed {len(papers)} unprocessed papers from queue")
    return papers


def sanitize_id(identifier: str) -> str:
    """Create a filesystem-safe directory name from an identifier."""
    safe = re.sub(r"[^a-zA-Z0-9_-]", "_", identifier)
    safe = re.sub(r"_+", "_", safe).strip("_")
    return safe[:80].lower()

# ---------------------------------------------------------------------------
# ID conversion: DOI → PMCID via NCBI ID Converter
# ---------------------------------------------------------------------------

def resolve_pmcid(session: requests.Session, doi: str, rate: RateLimiter) -> str | None:
    """Try to convert a DOI to a PMCID via the NCBI ID Converter API."""
    rate.wait("ncbi")
    resp = fetch_with_retry(
        session,
        "https://www.ncbi.nlm.nih.gov/pmc/utils/idconv/v1.0/",
        params={"ids": doi, "format": "json"},
    )
    if not resp or resp.status_code != 200:
        return None

    try:
        data = resp.json()
        records = data.get("records", [])
        if records and records[0].get("pmcid"):
            return records[0]["pmcid"]
    except (ValueError, KeyError, IndexError):
        pass
    return None


def resolve_pmid_from_doi(session: requests.Session, doi: str, rate: RateLimiter) -> str | None:
    """Convert DOI to PMID via NCBI ID Converter."""
    rate.wait("ncbi")
    resp = fetch_with_retry(
        session,
        "https://www.ncbi.nlm.nih.gov/pmc/utils/idconv/v1.0/",
        params={"ids": doi, "format": "json"},
    )
    if not resp or resp.status_code != 200:
        return None
    try:
        data = resp.json()
        records = data.get("records", [])
        if records and records[0].get("pmid"):
            return records[0]["pmid"]
    except (ValueError, KeyError, IndexError):
        pass
    return None


def resolve_doi_by_title(
    session: requests.Session, title: str, rate: RateLimiter,
    api_key: str = "",
) -> dict | None:
    """Resolve a paper title to DOI + PMCID via CrossRef and PubMed.

    Used for papers that only have journal references (e.g., "NEJM AI 2025")
    instead of structured identifiers.

    Returns dict with 'doi', 'pmcid', 'pmid' (any may be None), or None if
    no match found.
    """
    result: dict[str, str | None] = {"doi": None, "pmcid": None, "pmid": None}

    # Try CrossRef title search first
    rate.wait("crossref")
    resp = fetch_with_retry(
        session,
        "https://api.crossref.org/works",
        params={
            "query.bibliographic": title,
            "rows": "3",
            "select": "DOI,title,score",
        },
    )
    if resp and resp.status_code == 200:
        try:
            items = resp.json().get("message", {}).get("items", [])
            if items and items[0].get("score", 0) > 50:
                result["doi"] = items[0]["DOI"]
                log.info(f"  CrossRef title search → DOI {result['doi']} (score: {items[0]['score']:.0f})")
        except (ValueError, KeyError):
            pass

    # Try PubMed title search
    if not result["doi"]:
        rate.wait("ncbi")
        params: dict[str, Any] = {
            "db": "pubmed",
            "term": f"{title}[Title]",
            "retmode": "json",
            "retmax": "1",
        }
        if api_key:
            params["api_key"] = api_key

        resp = fetch_with_retry(
            session,
            "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi",
            params=params,
        )
        if resp and resp.status_code == 200:
            try:
                ids = resp.json().get("esearchresult", {}).get("idlist", [])
                if ids:
                    result["pmid"] = ids[0]
                    log.info(f"  PubMed title search → PMID {result['pmid']}")

                    # Get DOI from summary
                    rate.wait("ncbi")
                    sum_params: dict[str, Any] = {
                        "db": "pubmed", "id": ids[0], "retmode": "json",
                    }
                    if api_key:
                        sum_params["api_key"] = api_key
                    sum_resp = fetch_with_retry(
                        session,
                        "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esummary.fcgi",
                        params=sum_params,
                    )
                    if sum_resp and sum_resp.status_code == 200:
                        article = sum_resp.json().get("result", {}).get(ids[0], {})
                        doi_entry = next(
                            (a for a in article.get("articleids", []) if a.get("idtype") == "doi"),
                            None,
                        )
                        if doi_entry:
                            result["doi"] = doi_entry["value"]
                            log.info(f"  PubMed → DOI {result['doi']}")
                        pmc_entry = next(
                            (a for a in article.get("articleids", []) if a.get("idtype") == "pmc"),
                            None,
                        )
                        if pmc_entry and pmc_entry.get("value"):
                            val = pmc_entry["value"]
                            result["pmcid"] = val if val.startswith("PMC") else f"PMC{val}"
            except (ValueError, KeyError):
                pass

    # If we got a DOI but no PMCID, try ID converter
    if result["doi"] and not result["pmcid"]:
        pmcid = resolve_pmcid(session, result["doi"], rate)
        if pmcid:
            result["pmcid"] = pmcid

    if result["doi"] or result["pmcid"] or result["pmid"]:
        return result
    return None


def resolve_pmid_to_ids(
    session: requests.Session, pmid: str, rate: RateLimiter,
) -> dict | None:
    """Resolve a bare PMID to DOI + PMCID via NCBI ID Converter."""
    rate.wait("ncbi")
    resp = fetch_with_retry(
        session,
        "https://www.ncbi.nlm.nih.gov/pmc/utils/idconv/v1.0/",
        params={"ids": pmid, "format": "json"},
    )
    if not resp or resp.status_code != 200:
        return None
    try:
        records = resp.json().get("records", [])
        if records:
            return {
                "doi": records[0].get("doi"),
                "pmcid": records[0].get("pmcid"),
                "pmid": pmid,
            }
    except (ValueError, KeyError):
        pass
    return None

# ---------------------------------------------------------------------------
# Tier 1A: PMC Full Text XML
# ---------------------------------------------------------------------------

def fetch_pmc_xml(
    session: requests.Session, pmcid: str, paper_dir: Path,
    rate: RateLimiter, api_key: str = "",
) -> bool:
    """Fetch full-text XML from PMC. Returns True on success."""
    rate.wait("ncbi")
    pmc_num = pmcid.replace("PMC", "")
    params = {"db": "pmc", "id": pmc_num, "rettype": "xml", "retmode": "xml"}
    if api_key:
        params["api_key"] = api_key

    resp = fetch_with_retry(
        session,
        "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi",
        params=params,
    )
    if not resp or resp.status_code != 200:
        return False

    text = resp.text
    if "<article" not in text:
        log.debug(f"  PMC response missing <article> tag for {pmcid}")
        return False

    (paper_dir / "fulltext.xml").write_text(text, encoding="utf-8")

    # Extract abstract from XML
    try:
        root = ET.fromstring(text)
        abstract_els = root.findall(".//abstract")
        if abstract_els:
            abstract_text = " ".join(
                "".join(el.itertext()) for el in abstract_els
            ).strip()
            if abstract_text:
                (paper_dir / "abstract.txt").write_text(abstract_text, encoding="utf-8")
    except ET.ParseError:
        log.warning(f"  Malformed XML from PMC for {pmcid}, saved raw response")

    log.info(f"  ✓ Tier 1A: PMC full-text XML ({pmcid})")
    return True

# ---------------------------------------------------------------------------
# Tier 1B: Europe PMC Full Text XML
# ---------------------------------------------------------------------------

def fetch_europmc_xml(
    session: requests.Session, pmcid: str, paper_dir: Path,
    rate: RateLimiter,
) -> bool:
    """Fetch full-text XML from Europe PMC."""
    rate.wait("europmc")
    resp = fetch_with_retry(
        session,
        f"https://www.ebi.ac.uk/europepmc/webservices/rest/{pmcid}/fullTextXML",
    )
    if not resp or resp.status_code != 200:
        return False

    text = resp.text
    if "<article" not in text and "<body" not in text:
        return False

    (paper_dir / "fulltext_europmc.xml").write_text(text, encoding="utf-8")
    log.info(f"  ✓ Tier 1B: Europe PMC full-text XML ({pmcid})")
    return True

# ---------------------------------------------------------------------------
# Tier 1C: Unpaywall Open Access PDF
# ---------------------------------------------------------------------------

def fetch_unpaywall_pdf(
    session: requests.Session, doi: str, paper_dir: Path,
    rate: RateLimiter, email: str,
) -> bool:
    """Check Unpaywall for OA PDF. Download and extract text if found."""
    rate.wait("unpaywall")
    resp = fetch_with_retry(
        session,
        f"https://api.unpaywall.org/v2/{doi}",
        params={"email": email},
    )
    if not resp or resp.status_code != 200:
        return False

    try:
        data = resp.json()
    except ValueError:
        return False

    best = data.get("best_oa_location") or {}
    pdf_url = best.get("url_for_pdf")
    if not pdf_url:
        return False

    # Download the PDF
    rate.wait("unpaywall")
    pdf_resp = fetch_with_retry(session, pdf_url)
    if not pdf_resp or pdf_resp.status_code != 200:
        return False

    content_type = pdf_resp.headers.get("content-type", "")
    if "pdf" not in content_type and not pdf_resp.content[:5] == b"%PDF-":
        log.debug(f"  Unpaywall URL did not return a PDF for {doi}")
        return False

    pdf_path = paper_dir / "fulltext.pdf"
    pdf_path.write_bytes(pdf_resp.content)

    # Extract text from PDF
    extracted = extract_pdf_text(pdf_path)
    if extracted:
        (paper_dir / "fulltext_extracted.txt").write_text(extracted, encoding="utf-8")
        word_count = len(extracted.split())
        if word_count < 500:
            log.warning(f"  ⚠ Extracted text only {word_count} words (< 500)")

    log.info(f"  ✓ Tier 1C: Unpaywall OA PDF ({doi})")
    return True

# ---------------------------------------------------------------------------
# PDF text extraction
# ---------------------------------------------------------------------------

def extract_pdf_text(pdf_path: Path) -> str | None:
    """Extract text from PDF using pdfplumber (preferred) or PyMuPDF (fallback)."""
    if HAS_PDFPLUMBER:
        try:
            with pdfplumber.open(pdf_path) as pdf:
                pages = [p.extract_text() or "" for p in pdf.pages]
                return "\n\n".join(pages).strip() or None
        except Exception as e:
            log.warning(f"  pdfplumber extraction failed: {e}")

    if HAS_PYMUPDF:
        try:
            doc = pymupdf.open(str(pdf_path))
            text = "\n\n".join(page.get_text() for page in doc)
            doc.close()
            return text.strip() or None
        except Exception as e:
            log.warning(f"  PyMuPDF extraction failed: {e}")

    log.warning("  No PDF extraction library available (install pdfplumber or PyMuPDF)")
    return None

# ---------------------------------------------------------------------------
# Tier 2: PubMed Abstract + Metadata (always attempted)
# ---------------------------------------------------------------------------

def fetch_pubmed_metadata(
    session: requests.Session, paper: dict, paper_dir: Path,
    rate: RateLimiter, api_key: str = "",
) -> bool:
    """Fetch abstract and metadata from PubMed. Attempts PMID lookup if needed."""
    pmid = paper.get("pmid")
    doi = paper.get("doi")

    # Try to get PMID from DOI if we don't have one
    if not pmid and doi:
        pmid = resolve_pmid_from_doi(session, doi, rate)
        if pmid:
            paper["pmid"] = pmid

    # Try to get PMID from PMCID
    if not pmid and paper.get("pmcid"):
        rate.wait("ncbi")
        resp = fetch_with_retry(
            session,
            "https://www.ncbi.nlm.nih.gov/pmc/utils/idconv/v1.0/",
            params={"ids": paper["pmcid"], "format": "json"},
        )
        if resp and resp.status_code == 200:
            try:
                records = resp.json().get("records", [])
                if records:
                    pmid = records[0].get("pmid")
                    doi_from_conv = records[0].get("doi")
                    if pmid:
                        paper["pmid"] = pmid
                    if doi_from_conv and not doi:
                        paper["doi"] = doi_from_conv
                        doi = doi_from_conv
            except (ValueError, KeyError):
                pass

    if not pmid:
        return False

    # Fetch abstract XML from PubMed
    rate.wait("ncbi")
    params: dict[str, Any] = {
        "db": "pubmed", "id": pmid, "rettype": "xml", "retmode": "xml",
    }
    if api_key:
        params["api_key"] = api_key

    resp = fetch_with_retry(
        session,
        "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi",
        params=params,
    )
    if not resp or resp.status_code != 200:
        return False

    # Parse PubMed XML
    try:
        root = ET.fromstring(resp.text)
        article = root.find(".//PubmedArticle")
        if not article:
            return False

        medline = article.find(".//MedlineCitation")
        art_el = medline.find(".//Article") if medline else None
        if not art_el:
            return False

        # Extract metadata
        title_el = art_el.find(".//ArticleTitle")
        title = "".join(title_el.itertext()).strip() if title_el is not None else ""

        abstract_el = art_el.find(".//Abstract")
        abstract = ""
        if abstract_el is not None:
            parts = []
            for at in abstract_el.findall(".//AbstractText"):
                label = at.get("Label", "")
                text = "".join(at.itertext()).strip()
                if label:
                    parts.append(f"{label}: {text}")
                else:
                    parts.append(text)
            abstract = "\n\n".join(parts)

        # Authors
        authors = []
        for author in art_el.findall(".//Author"):
            last = author.findtext("LastName", "")
            first = author.findtext("ForeName", "")
            if last:
                authors.append(f"{last}, {first}" if first else last)

        # Journal
        journal_el = art_el.find(".//Journal")
        journal = ""
        if journal_el is not None:
            journal = journal_el.findtext(".//Title", "") or journal_el.findtext(".//ISOAbbreviation", "")

        # Year
        pub_date = art_el.find(".//Journal/JournalIssue/PubDate")
        year = pub_date.findtext("Year", "") if pub_date is not None else ""

        # DOI from PubMed
        for art_id in article.findall(".//ArticleId"):
            if art_id.get("IdType") == "doi":
                pubmed_doi = art_id.text
                if pubmed_doi and not doi:
                    paper["doi"] = pubmed_doi
                    doi = pubmed_doi

        # PMCID from PubMed
        for art_id in article.findall(".//ArticleId"):
            if art_id.get("IdType") == "pmc":
                pmc_val = art_id.text
                if pmc_val and not paper.get("pmcid"):
                    paper["pmcid"] = pmc_val if pmc_val.startswith("PMC") else f"PMC{pmc_val}"

        metadata = {
            "title": title,
            "authors": authors,
            "journal": journal,
            "year": year,
            "abstract": abstract,
            "doi": doi,
            "pmid": pmid,
            "pmcid": paper.get("pmcid"),
            "source": "pubmed",
        }

        (paper_dir / "metadata.json").write_text(
            json.dumps(metadata, indent=2, ensure_ascii=False), encoding="utf-8"
        )

        # Save abstract if not already written
        if abstract and not (paper_dir / "abstract.txt").exists():
            (paper_dir / "abstract.txt").write_text(abstract, encoding="utf-8")

        log.info(f"  ✓ Tier 2: PubMed metadata + abstract (PMID {pmid})")
        return True

    except ET.ParseError as e:
        log.warning(f"  Malformed PubMed XML: {e}")
        (paper_dir / "pubmed_raw.xml").write_text(resp.text, encoding="utf-8")
        return False

# ---------------------------------------------------------------------------
# Tier 3: CrossRef metadata fallback
# ---------------------------------------------------------------------------

def fetch_crossref_metadata(
    session: requests.Session, doi: str, paper_dir: Path,
    rate: RateLimiter,
) -> bool:
    """Fetch metadata from CrossRef (fallback when PubMed has no record)."""
    if (paper_dir / "metadata.json").exists():
        return True  # Already have metadata

    rate.wait("crossref")
    resp = fetch_with_retry(session, f"https://api.crossref.org/works/{doi}")
    if not resp or resp.status_code != 200:
        return False

    try:
        data = resp.json()
        work = data.get("message", {})

        title = work.get("title", [""])[0] if work.get("title") else ""
        authors = []
        for a in work.get("author", []):
            name = a.get("family", "")
            given = a.get("given", "")
            if name:
                authors.append(f"{name}, {given}" if given else name)

        container = work.get("container-title", [""])
        journal = container[0] if container else ""

        date_parts = (
            work.get("published-print", {}).get("date-parts", [[]])[0]
            or work.get("published-online", {}).get("date-parts", [[]])[0]
        )
        year = str(date_parts[0]) if date_parts else ""

        abstract = work.get("abstract", "")
        # CrossRef abstracts often have JATS XML tags
        abstract = re.sub(r"<[^>]+>", "", abstract).strip()

        metadata = {
            "title": title,
            "authors": authors,
            "journal": journal,
            "year": year,
            "abstract": abstract,
            "doi": doi,
            "source": "crossref",
        }

        (paper_dir / "metadata.json").write_text(
            json.dumps(metadata, indent=2, ensure_ascii=False), encoding="utf-8"
        )

        if abstract and not (paper_dir / "abstract.txt").exists():
            (paper_dir / "abstract.txt").write_text(abstract, encoding="utf-8")

        log.info(f"  ✓ Tier 3: CrossRef metadata ({doi})")
        return True

    except (ValueError, KeyError, IndexError) as e:
        log.warning(f"  CrossRef parse error: {e}")
        return False

# ---------------------------------------------------------------------------
# Tier 4: Semantic Scholar (last resort)
# ---------------------------------------------------------------------------

def fetch_semantic_scholar(
    session: requests.Session, doi: str, paper_dir: Path,
    rate: RateLimiter,
) -> bool:
    """Last-resort metadata + possible OA PDF from Semantic Scholar."""
    if (paper_dir / "metadata.json").exists():
        return True  # Already have metadata

    rate.wait("semantic_scholar")
    resp = fetch_with_retry(
        session,
        f"https://api.semanticscholar.org/graph/v1/paper/DOI:{doi}",
        params={"fields": "title,authors,year,abstract,journal,openAccessPdf"},
    )
    if not resp or resp.status_code != 200:
        return False

    try:
        data = resp.json()

        authors = [a.get("name", "") for a in data.get("authors", [])]
        journal = data.get("journal", {})
        journal_name = journal.get("name", "") if isinstance(journal, dict) else ""

        metadata = {
            "title": data.get("title", ""),
            "authors": authors,
            "journal": journal_name,
            "year": str(data.get("year", "")),
            "abstract": data.get("abstract", ""),
            "doi": doi,
            "source": "semantic_scholar",
        }

        (paper_dir / "metadata.json").write_text(
            json.dumps(metadata, indent=2, ensure_ascii=False), encoding="utf-8"
        )

        abstract = data.get("abstract", "")
        if abstract and not (paper_dir / "abstract.txt").exists():
            (paper_dir / "abstract.txt").write_text(abstract, encoding="utf-8")

        # Try OA PDF if available
        oa_pdf = data.get("openAccessPdf")
        if oa_pdf and oa_pdf.get("url") and not (paper_dir / "fulltext.pdf").exists():
            rate.wait("semantic_scholar")
            pdf_resp = fetch_with_retry(session, oa_pdf["url"])
            if pdf_resp and pdf_resp.status_code == 200:
                content = pdf_resp.content
                if content[:5] == b"%PDF-" or "pdf" in pdf_resp.headers.get("content-type", ""):
                    (paper_dir / "fulltext.pdf").write_bytes(content)
                    extracted = extract_pdf_text(paper_dir / "fulltext.pdf")
                    if extracted:
                        (paper_dir / "fulltext_extracted.txt").write_text(extracted, encoding="utf-8")
                    log.info(f"  ✓ Tier 4: Semantic Scholar OA PDF ({doi})")

        log.info(f"  ✓ Tier 4: Semantic Scholar metadata ({doi})")
        return True

    except (ValueError, KeyError) as e:
        log.warning(f"  Semantic Scholar parse error: {e}")
        return False

# ---------------------------------------------------------------------------
# Per-paper status
# ---------------------------------------------------------------------------

def determine_retrieval_tier(paper_dir: Path) -> str:
    if (paper_dir / "fulltext.xml").exists():
        return "PMC_XML"
    if (paper_dir / "fulltext_europmc.xml").exists():
        return "EUROPMC_XML"
    if (paper_dir / "fulltext.pdf").exists():
        return "UNPAYWALL_PDF"
    if (paper_dir / "abstract.txt").exists():
        return "ABSTRACT_ONLY"
    if (paper_dir / "metadata.json").exists():
        return "METADATA_ONLY"
    return "FAILED"


def write_status(paper: dict, paper_dir: Path, failure_reason: str | None = None,
                 needs_institutional: bool = False):
    tier = determine_retrieval_tier(paper_dir)

    status = {
        "id": paper["id"],
        "title": paper.get("title", ""),
        "retrieval_tier": tier,
        "full_text_available": tier in ("PMC_XML", "EUROPMC_XML", "UNPAYWALL_PDF"),
        "pdf_available": (paper_dir / "fulltext.pdf").exists(),
        "abstract_available": (paper_dir / "abstract.txt").exists(),
        "retrieval_date": datetime.now(timezone.utc).isoformat(),
        "failure_reason": failure_reason if tier == "FAILED" else None,
        "needs_institutional_access": needs_institutional and tier not in ("PMC_XML", "EUROPMC_XML", "UNPAYWALL_PDF"),
        "doi": paper.get("doi"),
        "pmcid": paper.get("pmcid"),
        "pmid": paper.get("pmid"),
    }

    (paper_dir / "status.json").write_text(
        json.dumps(status, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    return status

# ---------------------------------------------------------------------------
# Main retrieval pipeline (per paper)
# ---------------------------------------------------------------------------

def retrieve_paper(
    paper: dict,
    papers_dir: Path,
    session: requests.Session,
    rate: RateLimiter,
    cfg: dict,
) -> dict:
    """Run the full tiered retrieval for a single paper."""
    paper_dir = papers_dir / paper["id"]
    paper_dir.mkdir(parents=True, exist_ok=True)

    log.info(f"Paper #{paper['num']}: {paper['title'][:60]}...")

    doi = paper.get("doi")
    pmcid = paper.get("pmcid")
    pmid = paper.get("pmid")
    needs_institutional = False
    failure_reason = None

    # --- Pre-resolution: fill in missing identifiers ---

    # If we only have a PMID (e.g., misidentified PMC number), resolve to DOI/PMCID
    if pmid and not doi and not pmcid:
        resolved = resolve_pmid_to_ids(session, pmid, rate)
        if resolved:
            if resolved.get("doi"):
                doi = resolved["doi"]
                paper["doi"] = doi
                log.info(f"  PMID {pmid} → DOI {doi}")
            if resolved.get("pmcid"):
                pmcid = resolved["pmcid"]
                paper["pmcid"] = pmcid
                log.info(f"  PMID {pmid} → {pmcid}")

    # If no structured ID at all, try title-based DOI lookup
    if not doi and not pmcid and paper.get("needs_title_lookup"):
        log.info(f"  No structured ID — attempting title-based resolution...")
        resolved = resolve_doi_by_title(
            session, paper["title"], rate, cfg.get("ncbi_api_key", "")
        )
        if resolved:
            if resolved.get("doi"):
                doi = resolved["doi"]
                paper["doi"] = doi
            if resolved.get("pmcid"):
                pmcid = resolved["pmcid"]
                paper["pmcid"] = pmcid
            if resolved.get("pmid"):
                paper["pmid"] = resolved["pmid"]
        else:
            log.warning(f"  Title-based resolution found nothing for: {paper['title']}")

    # If we have a DOI but no PMCID, try to resolve it
    if doi and not pmcid:
        pmcid = resolve_pmcid(session, doi, rate)
        if pmcid:
            paper["pmcid"] = pmcid
            log.info(f"  Resolved DOI → {pmcid}")

    # --- Tier 1A: PMC Full Text XML ---
    full_text_found = False
    if pmcid:
        full_text_found = fetch_pmc_xml(
            session, pmcid, paper_dir, rate, cfg.get("ncbi_api_key", "")
        )
        if not full_text_found:
            log.debug(f"  Tier 1A miss: PMC XML not available for {pmcid}")
            needs_institutional = True

    # --- Tier 1B: Europe PMC ---
    if not full_text_found and pmcid:
        full_text_found = fetch_europmc_xml(session, pmcid, paper_dir, rate)
        if not full_text_found:
            log.debug(f"  Tier 1B miss: Europe PMC not available for {pmcid}")

    # --- Tier 1C: Unpaywall OA PDF ---
    if not full_text_found and doi:
        email = cfg.get("unpaywall_email", "")
        if email:
            full_text_found = fetch_unpaywall_pdf(session, doi, paper_dir, rate, email)
            if not full_text_found:
                log.debug(f"  Tier 1C miss: No OA PDF via Unpaywall for {doi}")
                needs_institutional = True

    # --- Tier 2: PubMed Abstract + Metadata (always attempt) ---
    fetch_pubmed_metadata(session, paper, paper_dir, rate, cfg.get("ncbi_api_key", ""))

    # --- Tier 3: CrossRef metadata fallback ---
    if doi and not (paper_dir / "metadata.json").exists():
        fetch_crossref_metadata(session, doi, paper_dir, rate)

    # --- Tier 4: Semantic Scholar (last resort) ---
    if doi and not (paper_dir / "metadata.json").exists():
        fetch_semantic_scholar(session, doi, paper_dir, rate)

    # If no identifier resolved at all (even after title-based lookup)
    if not doi and not pmcid and not paper.get("pmid"):
        failure_reason = f"No DOI or PMCID resolved (identifier: {paper.get('identifier_raw', 'none')})"

    status = write_status(paper, paper_dir, failure_reason, needs_institutional)
    return status

# ---------------------------------------------------------------------------
# Resumability
# ---------------------------------------------------------------------------

def should_skip(paper: dict, papers_dir: Path, skip_failed: bool) -> bool:
    """Check if paper already has a status.json and should be skipped."""
    status_path = papers_dir / paper["id"] / "status.json"
    if not status_path.exists():
        return False

    try:
        status = json.loads(status_path.read_text())
        tier = status.get("retrieval_tier", "")
        if tier == "FAILED":
            return skip_failed  # Skip failed only if flag set
        return True  # Skip already-processed
    except (json.JSONDecodeError, KeyError):
        return False

# ---------------------------------------------------------------------------
# Stage 2 handoff: Institutional access manifest
# ---------------------------------------------------------------------------

def write_institutional_manifest(
    all_statuses: list[dict], papers: list[dict], papers_dir: Path, cfg: dict,
):
    """Generate institutional_access_needed.md for manual browser retrieval."""
    needs_access = [s for s in all_statuses if s.get("needs_institutional_access")]
    if not needs_access:
        log.info("No papers need institutional access — skipping manifest")
        return

    ezproxy = cfg.get("ezproxy_prefix", "")
    # Build act priority map from original papers
    act_map = {p["id"]: p.get("act", "") for p in papers}

    lines = [
        "# Papers Requiring Institutional Access",
        f"Generated: {datetime.now(timezone.utc).isoformat()}",
        "",
        f"Stage 1 retrieved: {sum(1 for s in all_statuses if s['full_text_available'])} full text, "
        f"{sum(1 for s in all_statuses if s['abstract_available'] and not s['full_text_available'])} abstract only",
        "",
        "## Papers needing browser retrieval",
        "",
        "| # | Title | DOI | PMCID | EZproxy URL |",
        "|---|-------|-----|-------|-------------|",
    ]

    # Sort by act priority
    for i, s in enumerate(needs_access, 1):
        doi = s.get("doi", "")
        pmcid = s.get("pmcid", "")
        title = s.get("title", "")[:50]
        doi_url = f"https://doi.org/{doi}" if doi else ""
        ezproxy_url = f"{ezproxy}{doi_url}" if doi_url and ezproxy else "N/A"
        lines.append(f"| {i} | {title} | {doi} | {pmcid} | {ezproxy_url} |")

    lines.extend([
        "",
        "## Notes for browser session",
        f"- Log into EZproxy before starting",
        f"- Save PDFs to: `{papers_dir}/{{paper_id}}/fulltext.pdf`",
        '- After saving each PDF, update status.json: `retrieval_tier = "INSTITUTIONAL_PDF"`',
    ])

    (papers_dir / "institutional_access_needed.md").write_text(
        "\n".join(lines), encoding="utf-8"
    )
    log.info(f"Wrote institutional access manifest ({len(needs_access)} papers)")

# ---------------------------------------------------------------------------
# Retrieval report
# ---------------------------------------------------------------------------

def write_retrieval_report(
    all_statuses: list[dict], papers: list[dict], papers_dir: Path,
    start_time: float,
):
    """Write retrieval_report.md summarizing the run."""
    elapsed = time.monotonic() - start_time
    minutes = int(elapsed // 60)
    seconds = int(elapsed % 60)

    full_xml = sum(1 for s in all_statuses if s["retrieval_tier"] in ("PMC_XML", "EUROPMC_XML"))
    full_pdf = sum(1 for s in all_statuses if s["retrieval_tier"] == "UNPAYWALL_PDF")
    abstract_only = sum(1 for s in all_statuses if s["retrieval_tier"] == "ABSTRACT_ONLY")
    metadata_only = sum(1 for s in all_statuses if s["retrieval_tier"] == "METADATA_ONLY")
    failed = sum(1 for s in all_statuses if s["retrieval_tier"] == "FAILED")

    # Count total words from extracted text
    total_words = 0
    for s in all_statuses:
        paper_dir = papers_dir / s["id"]
        for txt_file in ("fulltext_extracted.txt", "abstract.txt"):
            p = paper_dir / txt_file
            if p.exists():
                total_words += len(p.read_text().split())
                break  # Count best available, not both

    lines = [
        "# Retrieval Report",
        f"Run: {datetime.now(timezone.utc).isoformat()}",
        f"Duration: {minutes}m {seconds}s",
        f"Total papers: {len(all_statuses)}",
        "",
        "## Summary",
        f"- Full text XML: {full_xml}",
        f"- Full text PDF: {full_pdf}",
        f"- Abstract only: {abstract_only}",
        f"- Metadata only: {metadata_only}",
        f"- Failed: {failed}",
        f"- Total words retrieved: {total_words:,}",
        "",
        "## All Papers",
        "",
        "| # | Title | Tier | Full Text | Abstract | DOI |",
        "|---|-------|------|-----------|----------|-----|",
    ]

    for s in all_statuses:
        title = s.get("title", "")[:40]
        ft = "✓" if s["full_text_available"] else "✗"
        ab = "✓" if s["abstract_available"] else "✗"
        lines.append(
            f"| {s['id'][:20]} | {title} | {s['retrieval_tier']} | {ft} | {ab} | {s.get('doi', '')} |"
        )

    # Failures section
    failures = [s for s in all_statuses if s["retrieval_tier"] == "FAILED"]
    if failures:
        lines.extend(["", "## Failures", ""])
        for s in failures:
            lines.append(f"- **{s.get('title', s['id'])}**")
            lines.append(f"  Reason: {s.get('failure_reason', 'Unknown')}")
            lines.append(f"  DOI: {s.get('doi', 'N/A')} | PMCID: {s.get('pmcid', 'N/A')}")
            lines.append("")

    (papers_dir / "retrieval_report.md").write_text("\n".join(lines), encoding="utf-8")
    log.info(f"Wrote retrieval report: {full_xml + full_pdf} full text, {abstract_only} abstract, {failed} failed")

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="Open-access academic paper retrieval pipeline",
    )
    parser.add_argument(
        "queue_file", nargs="?",
        help="Path to markdown bibliography queue (overrides config.yaml)",
    )
    parser.add_argument(
        "--config", default="config.yaml",
        help="Path to config.yaml (default: ./config.yaml)",
    )
    parser.add_argument(
        "--papers-dir",
        help="Output directory for papers (overrides config.yaml)",
    )
    parser.add_argument(
        "--skip-failed", action="store_true",
        help="Skip papers that previously failed (don't re-attempt)",
    )
    parser.add_argument(
        "--verbose", "-v", action="store_true",
        help="Enable debug logging",
    )
    args = parser.parse_args()

    if args.verbose:
        log.setLevel(logging.DEBUG)

    cfg = load_config(args.config)

    queue_file = args.queue_file or cfg["queue_file"]
    papers_dir = Path(args.papers_dir or cfg["papers_dir"]).expanduser()
    papers_dir.mkdir(parents=True, exist_ok=True)

    # Parse queue
    papers = parse_queue(queue_file)
    if not papers:
        log.error("No unprocessed papers found in queue")
        sys.exit(1)

    # Write normalized queue for Stage 2 handoff
    (papers_dir / "queue_normalized.json").write_text(
        json.dumps(papers, indent=2, ensure_ascii=False), encoding="utf-8"
    )

    # Setup
    rate = RateLimiter(cfg.get("rate_limits", {}))
    session = _session(cfg.get("user_agent", "research-retriever/1.0"))
    start_time = time.monotonic()

    # Process each paper
    all_statuses = []
    skipped = 0

    for paper in papers:
        if should_skip(paper, papers_dir, args.skip_failed):
            # Load existing status
            status_path = papers_dir / paper["id"] / "status.json"
            existing = json.loads(status_path.read_text())
            all_statuses.append(existing)
            skipped += 1
            log.info(f"  Skipped #{paper['num']} (already {existing['retrieval_tier']})")
            continue

        try:
            status = retrieve_paper(paper, papers_dir, session, rate, cfg)
            all_statuses.append(status)
        except Exception as e:
            log.error(f"  Unexpected error on #{paper['num']}: {e}")
            paper_dir = papers_dir / paper["id"]
            paper_dir.mkdir(parents=True, exist_ok=True)
            status = write_status(paper, paper_dir, str(e), needs_institutional=True)
            all_statuses.append(status)

    if skipped:
        log.info(f"Skipped {skipped} previously processed papers")

    # Generate reports
    write_institutional_manifest(all_statuses, papers, papers_dir, cfg)
    write_retrieval_report(all_statuses, papers, papers_dir, start_time)

    # Summary
    full = sum(1 for s in all_statuses if s["full_text_available"])
    abstract = sum(1 for s in all_statuses if s["abstract_available"] and not s["full_text_available"])
    failed = sum(1 for s in all_statuses if s["retrieval_tier"] == "FAILED")
    log.info(f"\nDone: {full} full text, {abstract} abstract only, {failed} failed out of {len(all_statuses)} papers")


if __name__ == "__main__":
    main()
