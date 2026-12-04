from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from keel.config.loader import build, load_env, load_file
from keel.config.snapshot import Config
from keel.errors import ConfigParseError, ConfigValidationError


class ConfigTests(unittest.TestCase):
    def test_defaults_are_sane(self):
        cfg = Config()
        self.assertEqual(cfg.port, 8000)
        self.assertEqual(cfg.workers, 1)
        self.assertEqual(cfg.parser, "auto")
        self.assertEqual(cfg.idle_timeout, 5.0)
        self.assertTrue(cfg.digest)

    def test_merge_is_immutable(self):
        base = Config(port=8000)
        merged = base.merge(port=9000)
        self.assertEqual(base.port, 8000)
        self.assertEqual(merged.port, 9000)
        self.assertIsNot(merged, base)

    def test_merge_rejects_unknown_keys(self):
        with self.assertRaises(TypeError):
            Config().merge(nonsense=1)

    def test_env_overrides(self):
        env = {
            "KEEL_PORT": "9999",
            "KEEL_LIFESPAN": "false",
            "KEEL_REQUEST_TIMEOUT": "1.5",
        }
        self.assertEqual(
            load_env(env),
            {"port": 9999, "lifespan": False, "request_timeout": 1.5},
        )
        with mock.patch.dict(os.environ, env, clear=False):
            cfg = build()
        self.assertEqual(cfg.port, 9999)
        self.assertFalse(cfg.lifespan)

    def test_toml_file_and_section(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "keel.toml"
            path.write_text(
                '[keel]\nport = 7001\nworkers = 2\nlog-level = "debug"\n',
                encoding="utf-8",
            )
            self.assertEqual(load_file(path)["port"], 7001)
            cfg = build(path)
            self.assertEqual(cfg.port, 7001)
            self.assertEqual(cfg.workers, 2)
            self.assertEqual(cfg.log_level, "debug")
            self.assertEqual(cfg.config_path, path)

    def test_unknown_keys_in_file_are_ignored(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "keel.toml"
            path.write_text("port = 7002\nfuture_option = 1\n", encoding="utf-8")
            self.assertEqual(load_file(path), {"port": 7002})

    def test_missing_file_raises(self):
        with self.assertRaises(ConfigParseError):
            load_file("does-not-exist.toml")

    def test_validation(self):
        with self.assertRaises(ConfigValidationError):
            Config(port=70000).validate()
        with self.assertRaises(ConfigValidationError):
            Config(parser="quic").validate()


if __name__ == "__main__":
    unittest.main()
