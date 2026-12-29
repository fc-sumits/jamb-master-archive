import os, re, json, sqlite3, urllib.parse
import requests
from bs4 import BeautifulSoup
import boto3

START_URL = "https://myschool.ng/classroom"
UA = "Mozilla/5.0 (compatible; JAMB-Archive-Research/1.0)"
s = requests.Session()
s.headers.update({"User-Agent": UA})

print("Fetching:", START_URL)
r = s.get(START_URL, timeout=30)
print("Status:", r.status_code, "Length:", len(r.text))
r.raise_for_status()

soup = BeautifulSoup(r.text, "lxml")
links = set()
for a in soup.find_all("a", href=True):
    href = urllib.parse.urljoin(START_URL, a["href"])
    if "/classroom" in urllib.parse.urlparse(href).path:
        links.add(href.split("#")[0])

print("Found classroom links:", len(links))

conn = sqlite3.connect("discovered_links.sqlite")
conn.execute("""
CREATE TABLE IF NOT EXISTS discovered_links (
    url TEXT PRIMARY KEY,
    exam TEXT,
    subject TEXT,
    year INTEGER
)
""")

YEAR_RE = re.compile(r"(19[7-9]\d|20[0-2]\d)")
EXAM_RE = re.compile(r"jamb|waec|neco|post.?utme", re.I)
SUBJECTS = [
    "english","mathematics","maths","biology","chemistry","physics",
    "economics","government","literature","geography","agriculture",
    "accounting","commerce","further-mathematics","crs","irs",
    "history","french","arabic","hausa","igbo","yoruba","music",
    "fine-art","technical-drawing","home-economics","food-and-nutrition",
    "computer","data-processing","civic-education","current-affairs"
]

rows = []
for u in sorted(links):
    p = urllib.parse.urlparse(u).path.lower()
    em = EXAM_RE.search(p)
    ym = YEAR_RE.search(p)
    subj = next((x for x in SUBJECTS if x in p), None)
    rows.append((u, em.group(0).upper() if em else None, subj, int(ym.group(1)) if ym else None))

conn.executemany("INSERT OR IGNORE INTO discovered_links VALUES (?,?,?,?)", rows)
conn.commit()

print("First 15 links:")
for u, ex, sub, yr in rows[:15]:
    print(" ", u, "|", ex, "|", sub, "|", yr)

with open("discovery_summary.json", "w") as f:
    json.dump({
        "status_code": r.status_code,
        "total_links": len(rows),
        "sample": rows[:50]
    }, f, indent=2)

s3 = boto3.client(
    "s3",
    endpoint_url=os.environ["B2_ENDPOINT"],
    aws_access_key_id=os.environ["B2_KEY_ID"],
    aws_secret_access_key=os.environ["B2_APP_KEY"],
    region_name="us-east-005"
)
bucket = os.environ["B2_BUCKET"]
for fname in ["discovered_links.sqlite", "discovery_summary.json"]:
    s3.upload_file(fname, bucket, fname)
    print("Uploaded:", fname)
