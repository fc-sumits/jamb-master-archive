#!/usr/bin/env python3
"""Export the archive to CSV/JSON and write a measured coverage report.

  python export.py                  # download the database from B2, write ./exports
  python export.py --upload         # ...and copy the files to B2 under exports/
  python export.py --db jamb.sqlite # use a local database
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path

from scraper import fetch_database, make_store, now, open_db

COLUMNS = ["id", "subject", "exam", "year", "question_number", "context_text", "question_text",
           "question_html_cleaned", "option_a", "option_b", "option_c", "option_d", "option_e",
           "correct_answer", "explanation", "explanation_html_cleaned", "image_keys",
           "content_hash", "duplicate_group_hash", "canonical_question_id", "source_site", "source_url"]


def export_questions(conn, out: Path) -> int:
    sql = f"SELECT {','.join(COLUMNS)} FROM questions ORDER BY subject, year, id"
    count = 0
    with open(out / "questions.csv", "w", newline="", encoding="utf-8-sig") as csv_file, \
         open(out / "questions.json", "w", encoding="utf-8") as json_file:
        writer = csv.DictWriter(csv_file, fieldnames=COLUMNS)
        writer.writeheader()
        json_file.write("[")
        for row in conn.execute(sql):
            record = dict(row)
            writer.writerow(record)
            record["image_keys"] = json.loads(record["image_keys"])
            json_file.write(("," if count else "") + "\n" + json.dumps(record, ensure_ascii=False))
            count += 1
        json_file.write("\n]\n")
    return count


def ranges(years: list[int]) -> str:
    """[1978, 1979, 1980, 1983] -> '1978-1980, 1983'"""
    groups: list[list[int]] = []
    for year in sorted(years):
        if groups and year == groups[-1][1] + 1:
            groups[-1][1] = year
        else:
            groups.append([year, year])
    return ", ".join(str(a) if a == b else f"{a}-{b}" for a, b in groups) or "none"


def coverage(conn, year_from: int, year_to: int) -> dict:
    """Per subject-year: collected / none_listed / incomplete / not_probed."""
    report: dict = {"generated_at": now(), "year_range": [year_from, year_to], "subjects": {}}
    subjects = [r[0] for r in conn.execute(
        "SELECT subject FROM discovered_links WHERE subject IS NOT NULL UNION "
        "SELECT subject FROM questions ORDER BY 1")]
    for subject in subjects:
        counts = {r["year"]: dict(r) for r in conn.execute(
            "SELECT year, COUNT(*) questions, COUNT(correct_answer) answered, COUNT(explanation) explained, "
            "SUM(image_keys != '[]') with_images FROM questions WHERE subject=? GROUP BY year", (subject,))}
        probed, open_pages = set(), {}
        for r in conn.execute("SELECT year, link_type, status FROM discovered_links WHERE subject=? "
                              "AND link_type IN ('year_page','question_page')", (subject,)):
            if r["link_type"] == "year_page":
                probed.add(r["year"])
            if r["status"] in ("pending", "failed"):
                open_pages[r["year"]] = open_pages.get(r["year"], 0) + 1
        years = {}
        all_years = set(range(year_from, year_to + 1)) | {y for y in counts if y}
        for year in sorted(all_years):
            stats = {k: v for k, v in counts.get(year, {}).items() if k != "year"}
            if open_pages.get(year):
                status = "incomplete"
                stats["unfinished_pages"] = open_pages[year]
            elif stats.get("questions"):
                status = "collected"
            elif year in probed:
                status = "none_listed"
            else:
                status = "not_probed"
            years[str(year)] = {"status": status, **stats}
        report["subjects"][subject] = years
    return report


def report_text(report: dict) -> str:
    lines = [f"JAMB archive coverage, {report['generated_at']}",
             "'none listed' = the site's listing was fetched and showed nothing for that year.",
             "It does not mean JAMB set no paper. 'incomplete' years are still being scraped.", ""]
    for subject, years in report["subjects"].items():
        by = lambda s: [int(y) for y, v in years.items() if v["status"] == s]
        total = sum(v.get("questions", 0) for v in years.values())
        answered = sum(v.get("answered", 0) for v in years.values())
        explained = sum(v.get("explained", 0) for v in years.values())
        lines += [f"{subject}: {total} questions, {answered} with answers, {explained} with explanations",
                  f"  collected:   {ranges(by('collected'))}",
                  f"  none listed: {ranges(by('none_listed'))}",
                  f"  incomplete:  {ranges(by('incomplete'))}",
                  f"  not probed:  {ranges(by('not_probed'))}", ""]
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db", type=Path, help="local database (skips the download)")
    parser.add_argument("--out", type=Path, default=Path("exports"))
    parser.add_argument("--upload", action="store_true", help="copy the exports to B2")
    parser.add_argument("--year-from", type=int, default=1978)
    parser.add_argument("--year-to", type=int, default=2026)
    args = parser.parse_args()

    store = make_store() if (args.upload or not args.db) else None
    db_path = args.db or Path("export_copy.sqlite")
    if not args.db and not fetch_database(store, db_path):
        print("No database in storage yet. Run scraper.py first.")
        return 1
    if not db_path.exists():
        print(f"{db_path} not found")
        return 1

    args.out.mkdir(parents=True, exist_ok=True)
    conn = open_db(db_path)
    count = export_questions(conn, args.out)
    report = coverage(conn, args.year_from, args.year_to)
    (args.out / "coverage_report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    (args.out / "coverage_report.txt").write_text(report_text(report), encoding="utf-8")
    print(f"Exported {count} questions to {args.out}/")

    if args.upload:
        for path in sorted(args.out.iterdir()):
            key = f"exports/{path.name}"
            store.put_file(key, path, "application/octet-stream")
            store.prune_versions(key, 1)
        print("Uploaded to exports/ in the bucket")
    return 0


if __name__ == "__main__":
    sys.exit(main())
