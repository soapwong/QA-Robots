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

            # Double-slash prefix for absolute path in Claude Code permission rules
            ws_double = "//" + str((root / "bot-workspace").resolve()).lstrip("/")
            self.assertIn(f"Read({ws_double}/**)", allow)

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
