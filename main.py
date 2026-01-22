"""Main function."""

# %%
from concurrent.futures import ThreadPoolExecutor, as_completed
from pprint import pprint

import polars as pl
import pycountry
import requests
from loguru import logger
from rich.progress import track

CROSSREF_WORKS_URL = "https://api.crossref.org/works"

HEADERS = {
    "User-Agent": "Affiliation-Country-Resolver/1.0 (mailto:rishabhwanjari1@gmail.com)",
}

SUCCESS_CODE = 200


def find_doi_from_title(title: str, author: str | None = None) -> str | None:
    """Find the DOI of the paper from the title.

    Parameters
    ----------
    title : str
        The title of the paper.
    author : str | None, optional
        The author of the paper, by default None

    Returns
    -------
    str | None
        The DOI of the paper, if found.

    """
    params = {"query.title": title, "rows": 1}
    if author:
        params["query.author"] = author

    r: requests.Response = requests.get(
        CROSSREF_WORKS_URL,
        params=params,
        headers=HEADERS,
        timeout=10,
    )
    if r.status_code != SUCCESS_CODE:
        return None

    items = r.json().get("message", {}).get("items", [])
    if not items:
        return None

    return items[0].get("DOI")


def extract_country_from_affiliation(text: str) -> str | None:
    """Use pycountry to extract the country from the affiliation text.

    Parameters
    ----------
    text : str
        The affiliation text.

    Returns
    -------
    str | None
        The country, if found.

    """
    if not text:
        return None

    text_lower = text.lower()
    for country in pycountry.countries:
        if country.name.lower() in text_lower:
            return country.name
    return None


def get_first_author_country(doi: str) -> tuple[str | None, str | None]:
    """Get the first author and country from the DOI.

    Parameters
    ----------
    doi : str
        The DOI of the paper.

    Returns
    -------
    tuple[str | None, str | None]
        The first author and country, if found.

    """
    url = f"{CROSSREF_WORKS_URL}/{doi}"
    r: requests.Response = requests.get(url, headers=HEADERS, timeout=10)
    if r.status_code != SUCCESS_CODE:
        return None, None

    item = r.json().get("message", {})
    authors = item.get("author", [])
    if not authors:
        return None, None

    first_author = authors[0]
    # logger.info(pprint(first_author))
    family_name = first_author.get("family")

    affiliations = first_author.get("affiliation", [])
    logger.debug(affiliations)
    if not affiliations:
        return family_name, None

    aff_text = affiliations[0].get("name", "")
    logger.debug(aff_text)
    country = extract_country_from_affiliation(aff_text)

    return first_author["given"] + " " + family_name, country


def process_row(row: dict) -> dict:
    """So that I can use multiprocessing."""
    title = row.get("Title")
    authors = row.get("Authors", "")
    first_author_name = authors.split(",")[0] if authors else None

    doi = find_doi_from_title(title, first_author_name)  # ty:ignore[invalid-argument-type]

    if not doi:
        return {"Title": title, "DOI": None, "First_Author": None, "Country": None}

    first_author, country = get_first_author_country(doi)
    return {
        "Title": title,
        "DOI": doi,
        "First_Author": first_author,
        "Country": country,
    }


def main() -> None:
    """Main function."""  # noqa: D401
    df = pl.read_csv("michael_sprenger_papers_pop8.csv")
    df = df.head(10)
    results = []

    with ThreadPoolExecutor(max_workers=20) as executor:
        futures = [
            executor.submit(process_row, row) for row in df.iter_rows(named=True)
        ]

        for future in as_completed(futures):
            results.append(future.result())  # noqa: PERF401

    out_df = pl.DataFrame(results)

    out_df.write_csv("first_author_countries.csv")

    # Country summary
    summary = out_df.group_by("Country").len().sort("len", descending=True)

    logger.info(summary)

    summary.write_csv("country_summary.csv")


if __name__ == "__main__":
    main()
