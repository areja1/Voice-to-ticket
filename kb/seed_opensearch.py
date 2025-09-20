import os, glob
from opensearchpy import OpenSearch


OS_URL = os.getenv("OPENSEARCH_URL", "http://localhost:9200")
INDEX = os.getenv("OPENSEARCH_INDEX", "kb")


client = OpenSearch(OS_URL, verify_certs=False)


client.indices.create(index=INDEX, ignore=400, body={
"mappings": {"properties": {"title": {"type":"text"}, "body": {"type":"text"}}}
})


for path in glob.glob("kb/seed_docs/*.md"):
    name = os.path.splitext(os.path.basename(path))[0]
    with open(path, "r", encoding="utf-8") as f:
        body = f.read()
    doc = {"title": name.replace("_", " ").title(), "body": body}
    client.index(index=INDEX, id=name, body=doc, refresh=True)


print("Seeded KB to index:", INDEX)