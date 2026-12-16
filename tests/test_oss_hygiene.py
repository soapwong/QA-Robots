import os
import re
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent

TEXT_EXTS = {".py", ".md", ".json", ".toml", ".txt", ".yml", ".yaml", ".example", ""}

HOST_USER_PATH_RE = re.compile(r"/(?:Users|home)/[A-Za-z0-9._-]+(?:/|\b)")
SAFE_DEMO_USER_PATHS = {"/Users/yourname", "/home/yourname", "/Users/username", "/home/username"}
REAL_PHONE_RE = re.compile(r"(?<!\d)1[3-9]\d{9}(?!\d)")
SAFE_DEMO_PHONES = {"13800138000", "13900139000"}
REAL_SECRET_RE = re.compile(
    r"(?:\bsk-[A-Za-z0-9_-]{20,}\b|\bAKIA[0-9A-Z]{16}\b|\bghp_[A-Za-z0-9]{30,}\b)"
)


def _load_extra_terms() -> list[str]:
    """Optional external blocklist file (outside git) for pre-release audits via QABOT_HYGIENE_EXTRA_TERMS_FILE."""
    raw_path = (os.environ.get("QABOT_HYGIENE_EXTRA_TERMS_FILE") or "").strip()
    if not raw_path:
        return []
    fp = Path(raw_path).expanduser()
    if not fp.is_file():
        return []
    return [
        line.strip()
        for line in fp.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]


class TestOssHygiene(unittest.TestCase):
    def test_no_host_paths_phones_or_secrets_in_repo(self) -> None:
        extra_terms = _load_extra_terms()
        violations: list[str] = []

        for path in sorted(REPO_ROOT.rglob("*")):
            if not path.is_file():
                continue
            rel = path.relative_to(REPO_ROOT).as_posix()
            if rel.startswith((".git/", "runtime/", "__pycache__/")) or "/__pycache__/" in rel:
                continue
            if path.suffix not in TEXT_EXTS and path.name not in ("sqlq", "sqlx", "gitq", "qabot", "LICENSE", ".gitignore", ".env.example"):
                continue
            try:
                content = path.read_text(encoding="utf-8")
            except UnicodeDecodeError:
                continue

            for m in HOST_USER_PATH_RE.finditer(content):
                matched = m.group(0).rstrip("/")
                if matched not in SAFE_DEMO_USER_PATHS:
                    violations.append(f"{rel}: contains hardcoded host user path `{matched}`")

            for m in REAL_PHONE_RE.finditer(content):
                num = m.group(0)
                if num not in SAFE_DEMO_PHONES:
                    violations.append(f"{rel}: contains potential phone `{num}`")

            if REAL_SECRET_RE.search(content):
                violations.append(f"{rel}: contains potential secret key")

            if extra_terms:
                lower = content.lower()
                for term in extra_terms:
                    if term.lower() in lower:
                        violations.append(f"{rel}: contains blocked term from external list `{term}`")

        self.assertEqual(violations, [], "\n".join(violations))


if __name__ == "__main__":
    unittest.main()
