import json
from pathlib import Path
from urllib.request import urlopen

URL = "https://jsonplaceholder.typicode.com/posts"

output_dir = Path(__file__).resolve().parents[1] / "sample_data"

with urlopen(URL, timeout=60) as response:
    posts = json.load(response)

posts = sorted(posts, key=lambda post: post["id"])

assert [post["id"] for post in posts] == list(range(1, 101))

batches = {
    "batch_001": posts[:50],
    "batch_002": posts[50:]
}

for batch_id, records in batches.items():
    path = output_dir / f"{batch_id}.json"

    with path.open("w", encoding="utf-8") as file:
        json.dump(records, file, ensure_ascii=False, indent=2)

    print(f"{batch_id}: {len(records)} records")
