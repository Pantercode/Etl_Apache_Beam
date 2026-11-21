"""Gera um arquivo horário sintético no formato do GH Archive para o teste
ponta a ponta do CI, sem depender de rede.

    python tests/fixtures/make_sample.py <pasta-da-landing>
"""

from __future__ import annotations

import gzip
import hashlib
import json
import sys
from pathlib import Path

HOUR = "2024-01-15T15"


def events() -> list[dict]:
    repo_meta = {
        "id": 10,
        "full_name": "acme/api",
        "owner": {"login": "acme", "type": "Organization"},
        "description": "API",
        "fork": False,
        "language": "Python",
        "default_branch": "main",
        "stargazers_count": 5,
        "forks_count": 1,
        "open_issues_count": 0,
        "license": {"key": "mit"},
        "topics": [],
        "created_at": "2020-01-01T00:00:00Z",
        "pushed_at": "2024-01-15T14:00:00Z",
    }
    out = []
    for i in range(40):
        actor = {
            "id": 100 + i % 5,
            "login": f"dev{i % 5}",
            "display_login": f"dev{i % 5}",
            "avatar_url": f"https://avatars/{i % 5}",
        }
        repo = {"id": 10 + i % 3, "name": f"acme/repo{i % 3}" if i % 3 else "acme/api"}
        base = {
            "id": str(1000 + i),
            "actor": actor,
            "repo": repo,
            "public": True,
            "created_at": f"{HOUR}:{i:02d}:00Z",
            "org": {"id": 1, "login": "acme"},
        }
        if i % 4 == 0:
            out.append(
                {
                    **base,
                    "type": "PullRequestEvent",
                    "payload": {
                        "action": "opened" if i % 8 else "closed",
                        "number": i,
                        "pull_request": {
                            "id": 5000 + i,
                            "number": i,
                            "state": "open",
                            "title": "feat",
                            "user": {"id": actor["id"], "login": actor["login"], "type": "User"},
                            "merged": i % 8 == 0,
                            "additions": 10,
                            "deletions": 2,
                            "changed_files": 1,
                            "commits": 1,
                            "created_at": "2024-01-15T10:00:00Z",
                            "base": {"ref": "main", "repo": repo_meta},
                            "head": {"ref": "feat", "repo": repo_meta},
                        },
                    },
                }
            )
        elif i % 4 == 1:
            out.append({**base, "type": "WatchEvent", "payload": {"action": "started"}})
        else:
            out.append(
                {
                    **base,
                    "type": "PushEvent",
                    "payload": {
                        "push_id": 9000 + i,
                        "size": 2,
                        "distinct_size": 2,
                        "ref": "refs/heads/main",
                        "head": "abc",
                        "before": "def",
                        "commits": [
                            {
                                "sha": f"s{i}a",
                                "author": {"email": "a@x.com", "name": "A"},
                                "message": "fix",
                                "distinct": True,
                            },
                            {
                                "sha": f"s{i}b",
                                "author": {"email": "b@x.com", "name": "B"},
                                "message": "docs",
                                "distinct": True,
                            },
                        ],
                    },
                }
            )
    return out


def main(folder: str) -> None:
    target = Path(folder) / "2024-01-15-15.json.gz"
    target.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(target, "wt", encoding="utf-8") as fh:
        for e in events():
            fh.write(json.dumps(e) + "\n")
        fh.write("{linha quebrada\n")  # precisa cair na dead-letter
    manifest = {
        "batch_id": "2024011515",
        "source_url": "fixture://sintetico",
        "landing_path": str(target),
        "bytes": target.stat().st_size,
        "sha256": hashlib.sha256(target.read_bytes()).hexdigest(),
        "downloaded_at": "2024-01-15T16:05:00+00:00",
    }
    target.with_suffix(".manifest.json").write_text(json.dumps(manifest, indent=2))
    print(f"amostra gravada em {target}")


if __name__ == "__main__":
    main(sys.argv[1])
