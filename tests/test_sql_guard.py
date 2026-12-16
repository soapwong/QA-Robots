import importlib.machinery
import importlib.util
import json
import subprocess
import unittest
from pathlib import Path
from unittest import mock

from tools.sql_drivers import (
    CommandSqlDriver,
    MysqlDsnDriver,
    MysqlLoginPathDriver,
    SqlDriverError,
    resolve_instance_spec,
)
from tools.sql_drivers.mysql_login_path import parse_mysql_xml_rows

REPO_ROOT = Path(__file__).resolve().parent.parent

_sqlq_loader = importlib.machinery.SourceFileLoader("sqlq_mod", str(REPO_ROOT / "tools" / "sqlq"))
_sqlq_spec = importlib.util.spec_from_loader("sqlq_mod", _sqlq_loader)
assert _sqlq_spec is not None
sqlq = importlib.util.module_from_spec(_sqlq_spec)
_sqlq_loader.exec_module(sqlq)

_sqlx_loader = importlib.machinery.SourceFileLoader("sqlx_mod", str(REPO_ROOT / "tools" / "sqlx"))
_sqlx_spec = importlib.util.spec_from_loader("sqlx_mod", _sqlx_loader)
assert _sqlx_spec is not None
sqlx = importlib.util.module_from_spec(_sqlx_spec)
_sqlx_loader.exec_module(sqlx)


class TestSqlGuardAndDrivers(unittest.TestCase):
    def test_sql_validation_blocks_writes_comments_and_cross_db(self) -> None:
        ok_sql, lead = sqlq.validate_and_rewrite_sql("SELECT id, name FROM users WHERE id = 1", allowed_schema="app_db")
        self.assertEqual(lead, "SELECT")
        self.assertIn("LIMIT 200", ok_sql)

        # String literal containing semicolons / keywords should be allowed
        lit_sql, _ = sqlq.validate_and_rewrite_sql("SELECT id FROM logs WHERE msg = 'a;DROP TABLE x'", allowed_schema="app_db")
        self.assertIn("'a;DROP TABLE x'", lit_sql)

        bad_cases = [
            "DELETE FROM users WHERE id = 1",
            "SELECT * FROM users; DROP TABLE users",
            "SELECT * FROM users -- comment",
            "SELECT * FROM users /* block */",
            "SELECT * FROM other_db.users",
            "SELECT * FROM information_schema.tables",
            "SELECT * FROM users LIMIT 9999",
            "EXPLAIN ANALYZE SELECT * FROM users",
            "SHOW DATABASES",
            "SELECT * FROM users WHERE id IN (" + ",".join(str(i) for i in range(105)) + ")",
        ]
        for sql in bad_cases:
            with self.assertRaises(sqlq.SqlValidationError, msg=f"should reject: {sql}"):
                sqlq.validate_and_rewrite_sql(sql, allowed_schema="app_db")

    def test_explain_rejects_full_table_scan(self) -> None:
        total, reason = sqlq.estimate_explain_rows([{"id": 1, "table": "orders", "type": "ALL", "rows": 50000}])
        self.assertEqual(total, 50000)
        self.assertIsNotNone(reason)
        self.assertIn("SHOW INDEX", reason or "")

    def test_sqlx_split_base_and_batch_sql(self) -> None:
        head, where = sqlx.split_base_sql("SELECT id, name FROM orders WHERE status = 1")
        self.assertEqual(head, "SELECT id, name FROM orders")
        self.assertEqual(where, "status = 1")
        b1 = sqlx.build_batch_sql(head, where, "id", 100)
        self.assertEqual(b1, "SELECT id, name FROM orders WHERE (status = 1) AND id > 100 ORDER BY id LIMIT 500")

        with self.assertRaises(sqlx.ExportError):
            sqlx.split_base_sql("SELECT id FROM orders")
        with self.assertRaises(sqlx.ExportError):
            sqlx.split_base_sql("SELECT id FROM orders WHERE status = 1 ORDER BY id")

    def test_sql_drivers_resolution_and_execution(self) -> None:
        drv_name, cfg = resolve_instance_spec("login-path:ro_prod")
        self.assertEqual(drv_name, "mysql-login-path")
        self.assertEqual(cfg["login_path"], "ro_prod")

        xml_out = """<?xml version="1.0"?>
        <resultset statement="SELECT 1">
          <row>
            <field name="id">42</field>
            <field name="note" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:nil="true" />
          </row>
        </resultset>"""
        rows = parse_mysql_xml_rows(xml_out)
        self.assertEqual(rows, [{"id": 42, "note": None}])

        with mock.patch("tools.sql_drivers.mysql_login_path.subprocess.run", return_value=subprocess.CompletedProcess([], 0, stdout=xml_out, stderr="")) as m_lp:
            lp_rows = MysqlLoginPathDriver().execute({"login_path": "ro_prod"}, "app_db", "SELECT 1")
            self.assertEqual(lp_rows[0]["id"], 42)
            self.assertIn("--login-path=ro_prod", m_lp.call_args[0][0])

        with mock.patch.dict("os.environ", {"MYSQL_USER": "ro_user", "MYSQL_PASSWORD": "secret"}):
            with mock.patch("tools.sql_drivers.mysql_dsn.subprocess.run", return_value=subprocess.CompletedProcess([], 0, stdout=xml_out, stderr="")) as m_dsn:
                dsn_rows = MysqlDsnDriver().execute({"host": "127.0.0.1"}, "app_db", "SELECT 1")
                self.assertEqual(dsn_rows[0]["id"], 42)
                self.assertEqual(m_dsn.call_args.kwargs["env"]["MYSQL_PWD"], "secret")

        cmd_ok = subprocess.CompletedProcess([], 0, stdout=json.dumps({"ok": True, "data": [{"id": 7}]}), stderr="")
        with mock.patch("tools.sql_drivers.command.subprocess.run", return_value=cmd_ok) as m_cmd:
            c_rows = CommandSqlDriver().execute(
                {"command": ["my-cli", "-i", "{instance}", "-s", "{schema}", "-q", "{sql}"], "instance": "prod-ro"},
                "app_db",
                "SELECT 7",
            )
            self.assertEqual(c_rows, [{"id": 7}])
            self.assertEqual(m_cmd.call_args[0][0], ["my-cli", "-i", "prod-ro", "-s", "app_db", "-q", "SELECT 7"])

        with self.assertRaises(SqlDriverError):
            CommandSqlDriver().execute({}, "app_db", "SELECT 1")


if __name__ == "__main__":
    unittest.main()
