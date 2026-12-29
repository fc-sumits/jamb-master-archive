import os, re, json, time, urllib.parse
import requests
from bs4 import BeautifulSoup
import boto3

START_URL = "https://myschool.ng/classroom"
UA = "Mozilla/5.0 (compatible; JAMB-Archive-Research/1.0)"
s = requests.Session()
s.headers.update({"User-Agent": UA})

print("Fetching:", START_URL)
r = s.get(START_URL, timeout=30)
r.raise_for_status()
soup = BeautifulSoup(r.text, "lxml")

subject_links = set()
for a in soup.find_all("a", href=True):
    href = urllib.parse.urljoin(START_URL, a["href"])
    path = urllib.parse.urlparse(href).path
    if "/classroom/" in path and path.count("/") >= 2:
        subject_links.add(href.split("#")[0])

subject_links = sorted(subject_links)
print("Subject links to check:", len(subject_links))

jamb_links = {}
all_deep_links = set()

for i, subj_url in enumerate(subject_links[:130], 1):
    try:
        time.sleep(0.3)
        resp = s.get(subj_url, timeout=20)
        if resp.status_code != 200:
            print(f"[{i}] {resp.status_code} {subj_url}")
            continue
        page = BeautifulSoup(resp.text, "lxml")
        found_here = []
        for a in page.find_all("a", href=True):
            href = urllib.parse.urljoin(subj_url, a["href"]).split("#")[0]
            low = href.lower()
            path = urllib.parse.urlparse(href).path.lower()
            if "/classroom/" not in path:
                continue
            if any(k in low for k in ["jamb", "past-question", "past_question", "utme", "exam"]):
                if href not in all_deep_links:
                    all_deep_links.add(href)
                    found_here.append(href)
                    jamb_links.setdefault(subj_url, []).append(href)
        print(f"[{i}/{len(subject_links)}] {subj_url} -> found {len(found_here)}")
    except Exception as e:
        print(f"[{i}] ERR {e} {subj_url}")

print("\nTOTAL DEEP CANDIDATE LINKS:", len(all_deep_links))
for u in sorted(all_deep_links)[:40]:
    print(" ", u)

with open("deep_summary.json", "w") as f:
    json.dump({
        "subjects_checked": len(subject_links),
        "total_deep_links": len(all_deep_links),
        "sample": sorted(all_deep_links)[:200],
        "by_subject_sample": {k: v[:5] for k, v in list(jamb_links.items())[:15]}
    }, f, indent=2)

s3 = boto3.client(
    "s3",
    endpoint_url=os.environ["B2_ENDPOINT"],
    aws_access_key_id=os.environ["B2_KEY_ID"],
    aws_secret_access_key=os.environ["B2_APP_KEY"],
    region_name="us-east-005"
)
bucket = os.environ["B2_BUCKET"]
s3.upload_file("deep_summary.json", bucket, "deep_summary.json")
print("Uploaded: deep_summary.json")
