import os
import sys
import math
import collections
from typing import Dict, Tuple, List

import pandas as pd  # optional, not required
from azure.storage.blob import BlobServiceClient

def human_size(num_bytes: int) -> str:
    if not num_bytes:
        return "0 B"
    units = ["B", "KB", "MB", "GB", "TB"]
    i = int(math.floor(math.log(num_bytes, 1024)))
    p = math.pow(1024, i)
    s = round(num_bytes / p, 2)
    return f"{s} {units[i]}"

def quick_container_overview(
    max_containers: int = None,
    max_depth: int = 2,
    max_items_per_level: int = 10,
    page_size: int = 1000,
    only_container: str = None,
):
    """
    Explore containers and virtual 'folders' in Azure Blob Storage.

    - max_depth: 1 for top-level folders only, 2 to include second-level breakdown.
    - max_items_per_level: limit printed items per section to keep output readable.
    - page_size: number of blobs per server-side page while listing.
    - only_container: if provided, only process this container name.
    """

    connection_string = os.environ.get("AZURE_CONNECTION_STRING_GREDRG41")
    if not connection_string:
        print("Error: AZURE_CONNECTION_STRING_GREDRG41 not set")
        return

    try:
        blob_service_client = BlobServiceClient.from_connection_string(connection_string)
    except Exception as e:
        print(f"Failed to create BlobServiceClient: {e}")
        return

    print("Storage Account Overview")
    print("=" * 80)

    try:
        containers_iter = blob_service_client.list_containers()
    except Exception as e:
        print(f"Failed to list containers: {e}")
        return

    container_count = 0
    for container in containers_iter:
        if only_container and container.name != only_container:
            continue

        if max_containers is not None and container_count >= max_containers:
            break
        container_count += 1

        container_client = blob_service_client.get_container_client(container.name)

        # Fetch container properties
        try:
            props = container_client.get_container_properties()
            public_access = getattr(props, "public_access", None)
            last_modified = getattr(props, "last_modified", None)
        except Exception:
            public_access = None
            last_modified = None

        print(f"\nContainer: {container.name}")
        print("-" * 80)
        print(f"  Public access: {public_access}")
        print(f"  Last modified: {last_modified}")

        # Accumulators
        total_files = 0
        total_bytes = 0

        # Top-level folder stats: folder -> (count, bytes)
        top_stats: Dict[str, Tuple[int, int]] = collections.defaultdict(lambda: [0, 0])

        # Second-level stats: (top, second) -> (count, bytes)
        second_stats: Dict[Tuple[str, str], Tuple[int, int]] = collections.defaultdict(lambda: [0, 0])

        # Root-level files (no '/')
        root_files: List[str] = []
        root_bytes = 0

        # Sample files overall and per top-level folder
        sample_overall: List[str] = []
        sample_per_top: Dict[str, List[str]] = collections.defaultdict(list)

        # Extension breakdown
        ext_stats: Dict[str, Tuple[int, int]] = collections.defaultdict(lambda: [0, 0])

        try:
            # IMPORTANT: pass page size to list_blobs, not to by_page, for wider SDK compatibility
            blob_iter = container_client.list_blobs(results_per_page=page_size)
            pager = blob_iter.by_page()  # do not pass results_per_page here

            for page in pager:
                for blob in page:
                    size = getattr(blob, "size", 0) or 0
                    name = blob.name
                    total_files += 1
                    total_bytes += size

                    # Extension (from filename part only)
                    ext = ""
                    tail = name.split("/")[-1]
                    if "." in tail:
                        ext = tail.split(".")[-1].lower()
                    ext_stats[ext][0] += 1
                    ext_stats[ext][1] += size

                    # Folder logic
                    if "/" in name:
                        top, rest = name.split("/", 1)
                        top_stats[top][0] += 1
                        top_stats[top][1] += size

                        # Sample per top-level folder
                        if len(sample_per_top[top]) < 5:
                            sample_per_top[top].append(name)

                        if max_depth >= 2 and "/" in rest:
                            second = rest.split("/", 1)[0]
                            second_stats[(top, second)][0] += 1
                            second_stats[(top, second)][1] += size
                    else:
                        root_files.append(name)
                        root_bytes += size

                    # Overall sample
                    if len(sample_overall) < 5:
                        sample_overall.append(name)

        except TypeError:
            # Fallback for very old SDKs where list_blobs may not accept results_per_page
            try:
                pager = container_client.list_blobs().by_page()
                for page in pager:
                    for blob in page:
                        size = getattr(blob, "size", 0) or 0
                        name = blob.name
                        total_files += 1
                        total_bytes += size
                        ext = ""
                        tail = name.split("/")[-1]
                        if "." in tail:
                            ext = tail.split(".")[-1].lower()
                        ext_stats[ext][0] += 1
                        ext_stats[ext][1] += size
                        if "/" in name:
                            top, rest = name.split("/", 1)
                            top_stats[top][0] += 1
                            top_stats[top][1] += size
                            if len(sample_per_top[top]) < 5:
                                sample_per_top[top].append(name)
                            if max_depth >= 2 and "/" in rest:
                                second = rest.split("/", 1)[0]
                                second_stats[(top, second)][0] += 1
                                second_stats[(top, second)][1] += size
                        else:
                            root_files.append(name)
                            root_bytes += size
                        if len(sample_overall) < 5:
                            sample_overall.append(name)
            except Exception as e:
                print(f"  Error listing blobs in {container.name}: {e}")
                continue
        except Exception as e:
            print(f"  Error listing blobs in {container.name}: {e}")
            continue

        # Summary
        print(f"  Files: {total_files}")
        print(f"  Total size: {human_size(total_bytes)}")

        # Root-level files
        if root_files:
            print("  Root-level files (no folders):")
            for nm in root_files[:max_items_per_level]:
                print(f"    - {nm}")
            if len(root_files) > max_items_per_level:
                print(f"    ... and {len(root_files) - max_items_per_level} more")
            print(f"  Root size: {human_size(root_bytes)}")

        # Top-level folders
        if top_stats:
            print("  Top-level folders:")
            top_sorted = sorted(top_stats.items(), key=lambda kv: kv[1][1], reverse=True)
            for i, (top, (cnt, bytes_)) in enumerate(top_sorted[:max_items_per_level], start=1):
                print(f"    {i}. {top}/  ({cnt} files, {human_size(bytes_)})")
                samples = sample_per_top.get(top, [])[:3]
                for s in samples:
                    print(f"       • {s}")
                if max_depth >= 2:
                    second_children = [(s, stats) for (t, s), stats in second_stats.items() if t == top]
                    if second_children:
                        second_sorted = sorted(second_children, key=lambda kv: kv[1][1], reverse=True)[:max_items_per_level]
                        print("       Subfolders:")
                        for j, (second, (scnt, sbytes)) in enumerate(second_sorted, start=1):
                            print(f"         - {top}/{second}/  ({scnt} files, {human_size(sbytes)})")
            other_count = max(0, len(top_stats) - max_items_per_level)
            if other_count:
                print(f"    ... and {other_count} more top-level folders")

        # Extension summary
        if ext_stats:
            print("  File types by extension:")
            ext_sorted = sorted(ext_stats.items(), key=lambda kv: kv[1][1], reverse=True)
            for ext, (cnt, bytes_) in ext_sorted[:max_items_per_level]:
                label = ext if ext else "(no ext)"
                print(f"    - {label}: {cnt} files, {human_size(bytes_)}")
            other_ext = max(0, len(ext_stats) - max_items_per_level)
            if other_ext:
                print(f"    ... and {other_ext} more types")

        # Overall sample
        if sample_overall:
            print("  Sample files across container:")
            for s in sample_overall:
                print(f"    - {s}")

    print("\nDone.")

if __name__ == "__main__":
    # You can set ONLY_CONTAINER to focus on a single container, e.g. "features"
    only_container = os.environ.get("ONLY_CONTAINER", "").strip() or "features"  # default to 'features'
    max_containers = int(os.environ.get("MAX_CONTAINERS", "0")) or None
    max_depth = int(os.environ.get("MAX_DEPTH", "2"))
    max_items = int(os.environ.get("MAX_ITEMS", "10"))
    page_size = int(os.environ.get("PAGE_SIZE", "1000"))

    quick_container_overview(
        max_containers=max_containers,
        max_depth=max_depth,
        max_items_per_level=max_items,
        page_size=page_size,
        only_container=only_container,
    )