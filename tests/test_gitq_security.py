import importlib.machinery
import importlib.util
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent

_gitq_loader = importlib.machinery.SourceFileLoader("gitq_mod", str(REPO_ROOT / "tools" / "gitq"))
_gitq_spec = importlib.util.spec_from_loader("gitq_mod", _gitq_loader)
assert _gitq_spec is not None
gitq = importlib.util.module_from_spec(_gitq_spec)
_gitq_loader.exec_module(gitq)


class TestGitqSecurity(unittest.TestCase):
    def test_validate_git_args_readonly_enforcement(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            repos_dir = Path(td).resolve()
            sample_repo = repos_dir / "sample-app"
            (sample_repo / ".git").mkdir(parents=True)

            orig_repos_dir = gitq.REPOS_DIR
            try:
                gitq.REPOS_DIR = repos_dir
                resolved = gitq.validate_git_args("sample-app", "log", ["-5", "--oneline"])
                self.assertEqual(resolved, sample_repo)

                gitq.validate_git_args("sample-app", "branch", ["-a", "--contains", "abc123"])
                gitq.validate_git_args("sample-app", "tag", ["-l", "v1.*"])

                bad_calls = [
                    ("../etc", "log", []),
                    ("sample-app", "push", ["origin", "main"]),
                    ("sample-app", "commit", ["-m", "x"]),
                    ("sample-app", "diff", ["--no-index", "/etc/passwd", "/etc/hosts"]),
                    ("sample-app", "log", ["--output=/tmp/x"]),
                    ("sample-app", "log", ["-O/tmp/x"]),
                    ("sample-app", "log", ["-c", "core.pager=cat"]),
                    ("sample-app", "log", ["--ext-diff"]),
                    ("sample-app", "branch", ["-D", "main"]),
                    ("sample-app", "branch", ["new-branch"]),
                    ("sample-app", "tag", ["-d", "v1.0"]),
                    ("sample-app", "remote", ["add", "evil", "https://example.com"]),
                    ("sample-app", "reflog", ["delete", "HEAD@{0}"]),
                ]
                for repo, sub, args in bad_calls:
                    with self.assertRaises(gitq.GitQueryError, msg=f"should block: {repo} {sub} {args}"):
                        gitq.validate_git_args(repo, sub, args)
            finally:
                gitq.REPOS_DIR = orig_repos_dir


if __name__ == "__main__":
    unittest.main()
