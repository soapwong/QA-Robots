import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from tools import gen_settings


class TestSettingsGenerator(unittest.TestCase):
    def test_build_settings_rules_and_readonly_cli(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td).resolve()
            (root / "bot-workspace" / "skills" / "demo-skill").mkdir(parents=True)
            cfg = {
                "im": {"adapter": "dingtalk_dws", "dws_readonly_docs_enabled": True},
                "sql_disabled": False,
                "readonly_cli": {
                    "allow_commands": ["kubectl get", "gh issue view"],
                    "deny_commands": ["kubectl delete"],
                    "deny_paths": ["/opt/secrets/**"],
                },
            }
            settings = gen_settings.build_settings(cfg, ["doc read", "wiki list", "mail read"], bot_root=root)
            perms = settings["permissions"]
            self.assertEqual(perms["defaultMode"], "dontAsk")

            allow = perms["allow"]
            deny = perms["deny"]

            # Double-slash prefix for POSIX absolute paths; forward-slash drive paths on Windows
            ws_posix = (root / "bot-workspace").resolve().as_posix()
            ws_rule = ("//" + ws_posix.lstrip("/")) if ws_posix.startswith("/") else ws_posix
            self.assertIn(f"Read({ws_rule}/**)", allow)

            # SQL enabled & custom readonly CLI
            self.assertIn("Bash(gitq *)", allow)
            self.assertIn("Bash(sqlq *)", allow)
            self.assertIn("Bash(sqlx *)", allow)
            self.assertIn("Bash(kubectl get *)", allow)
            self.assertIn("Bash(gh issue view *)", allow)

            # dws product whitelist only allows doc/wiki/aitable/sheet, never mail
            self.assertIn("Bash(dws doc read *)", allow)
            self.assertIn("Bash(dws wiki list *)", allow)
            self.assertNotIn("Bash(dws mail read *)", allow)

            # Dangerous commands, wait loops, and sensitive paths denied
            self.assertIn("Edit", deny)
            self.assertIn("Write", deny)
            self.assertIn("Bash(sleep *)", deny)
            self.assertIn("Bash(kubectl delete *)", deny)
            self.assertIn("Read(//opt/secrets/**)", deny)

    def test_to_permission_path_posix_and_windows(self) -> None:
        self.assertEqual(gen_settings.to_permission_path("/opt/secrets/**"), "//opt/secrets/**")
        self.assertEqual(gen_settings.to_permission_path("//**/.env"), "//**/.env")
        self.assertEqual(gen_settings.to_permission_path("~/.ssh/**"), "~/.ssh/**")
        self.assertEqual(gen_settings.to_permission_path("**/.env"), "**/.env")
        self.assertEqual(
            gen_settings.to_permission_path(r"C:\work\bot-workspace"),
            "C:/work/bot-workspace",
        )
        self.assertEqual(
            gen_settings.to_permission_path("D:/work/repo/.env"),
            "D:/work/repo/.env",
        )

    def test_load_dws_readonly_paths_token_boundary(self) -> None:
        schema = {
            "products": [
                {
                    "tools": [
                        # Non-blocked words containing set/put/stop/move substrings
                        {"effect": "read", "cli_path": "doc dataset list"},
                        {"effect": "read", "cli_path": "sheet output get"},
                        {"effect": "read", "cli_path": "wiki setup info"},
                        {"effect": "read", "cli_path": "aitable stopwatch-read"},
                        # Actual blocked verbs (space, hyphen, underscore separated)
                        {"effect": "read", "cli_path": "doc set title"},
                        {"effect": "read", "cli_path": "doc content-put"},
                        {"effect": "read", "cli_path": "wiki page_move"},
                        {"effect": "read", "cli_path": "aitable job-stop"},
                        {"effect": "read", "cli_path": "sheet row_delete"},
                        # Write effect or non-whitelisted product
                        {"effect": "write", "cli_path": "doc dataset update"},
                        {"effect": "read", "cli_path": "mail dataset list"},
                    ]
                }
            ]
        }
        paths = gen_settings.load_dws_readonly_paths(schema_json=schema)
        self.assertIn("doc dataset list", paths)
        self.assertIn("sheet output get", paths)
        self.assertIn("wiki setup info", paths)
        self.assertIn("aitable stopwatch-read", paths)
        for blocked in (
            "doc set title",
            "doc content-put",
            "wiki page_move",
            "aitable job-stop",
            "sheet row_delete",
            "doc dataset update",
            "mail dataset list",
        ):
            self.assertNotIn(blocked, paths)

    def test_dws_missing_gracefully_returns_empty(self) -> None:
        with mock.patch("tools.gen_settings.subprocess.run", side_effect=FileNotFoundError("no dws")):
            paths = gen_settings.load_dws_readonly_paths({"im": {"dws_bin": "nonexistent-dws"}})
            self.assertEqual(paths, [])

    def test_generate_settings_file_writes_output(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td).resolve()
            (root / "bot-workspace").mkdir(parents=True)
            (root / "config.json").write_text(json.dumps({"sql_disabled": True, "im": {"adapter": "webhook"}}), encoding="utf-8")
            out = gen_settings.generate_settings_file(root)
            self.assertTrue(out.is_file())
            data = json.loads(out.read_text(encoding="utf-8"))
            self.assertIn("Bash(sqlq *)", data["permissions"]["deny"])


if __name__ == "__main__":
    unittest.main()
