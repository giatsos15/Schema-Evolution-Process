import subprocess
import re
import json
import os

# Get last n commit SHAs for the file
def get_commit_shas(file_path, n=2):
    result = subprocess.run(
        ["git", "log", f"-{n}", "--pretty=format:%H", "--", file_path],
        stdout=subprocess.PIPE,
        text=True
    )
    return result.stdout.strip().split('\n')

# Get the content of the file at specific commit
def get_file_content_at_commit(file_path, sha):
    result = subprocess.run(
        ["git", "show", f"{sha}:{file_path}"],
        stdout=subprocess.PIPE,
        text=True
    )
    return result.stdout

# Convert Mermaid ERD syntax to structured JSON
def mermaid_to_json(content):
    entity_pattern = re.compile(r'(\w+)\s*{([^}]*)}', re.DOTALL)
    entities = entity_pattern.findall(content)
    json_list = []

    # extra columns
    excluded_columns = {"LoadDate", "LoadBatchID", "InsertedAt", "UpdatedAt"}

    for entity_name, fields_block in entities:
        fields = fields_block.strip().split('\n')
        for field in fields:
            field = field.strip()
            if not field or field.startswith('%%'):
                continue

            match = re.match(r'(\w+)\s+(\w+)(?:\s+(PK|FK))?', field)
            if match:
                data_type, column_name, constraint = match.groups()

                # ignore the extra columns
                if column_name in excluded_columns:
                    continue

                entry = {
                    "TABLE_NAME": entity_name,
                    "COLUMN_NAME": column_name,
                    "DATA_TYPE": data_type
                }
                if constraint == "PK":
                    entry["CONSTRAINT"] = "PRIMARY KEY"
                elif constraint == "FK":
                    entry["CONSTRAINT"] = "FOREIGN KEY"
                json_list.append(entry)
    return json_list

# Find differences between two schemas (added and removed)
def json_diff(json1, json2):
    set1 = set(tuple(sorted(d.items())) for d in json1)
    set2 = set(tuple(sorted(d.items())) for d in json2)
    added = [dict(t) for t in set2 - set1]
    removed = [dict(t) for t in set1 - set2]
    return {"added": added, "removed": removed}

# ---------- MAIN SCRIPT ----------

file_path = "./schema_evolution_raw/schemas/schema_diagram.mmd"  # Path to your Mermaid schema

# Output paths for generated schema files
output_dir = "./tmp_schema"
os.makedirs(output_dir, exist_ok=True)
path_prev_json = os.path.join(output_dir, "schema_prev.json")
path_last_json = os.path.join(output_dir, "schema_last.json")

# Step 1: Get last two git commit SHAs
shas = get_commit_shas(file_path, n=2)
if len(shas) < 2:
    raise Exception("At least 2 commits were not found for this file!")

last_sha, prev_sha = shas[0], shas[1]
print(f"Latest SHA: {last_sha}")
print(f"Previous SHA: {prev_sha}")

# Step 2: Get contents of each version
last_content = get_file_content_at_commit(file_path, last_sha)
prev_content = get_file_content_at_commit(file_path, prev_sha)

# Step 3: Convert Mermaid content to JSON
last_json = mermaid_to_json(last_content)
prev_json = mermaid_to_json(prev_content)

# Step 4: Save JSON files (optional but useful)
with open(path_last_json, "w", encoding="utf-8") as f:
    json.dump(last_json, f, indent=4, ensure_ascii=False)
with open(path_prev_json, "w", encoding="utf-8") as f:
    json.dump(prev_json, f, indent=4, ensure_ascii=False)

# Step 5: Compute differences between schemas
diff = json_diff(prev_json, last_json)

# Step 6: Print Differences
print("\n--- Added on latest commit ---")
print(json.dumps(diff["added"], indent=4, ensure_ascii=False))

print("\n--- Removed on latest commit---")
print(json.dumps(diff["removed"], indent=4, ensure_ascii=False))
