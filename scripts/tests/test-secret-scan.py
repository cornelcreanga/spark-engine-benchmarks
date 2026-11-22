#!/usr/bin/env python3
"""Check forced private paths, exact staged contents and compressed-artifact scanning."""
import contextlib
import gzip
import importlib.util
import io
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location('secret_scan', ROOT / 'scripts/checks/scan-secrets.py')
scanner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(scanner)
BINARY = os.environ.get('GITLEAKS_BIN') or shutil.which('gitleaks') or str(ROOT / 'build/tools/gitleaks/gitleaks')


class SecretScanTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix='sparkbench-secret-test-')
        self.root = Path(self.directory.name)
        subprocess.run(['git', 'init', '-q', str(self.root)], check=True)
        shutil.copy2(ROOT / '.gitleaks.toml', self.root / '.gitleaks.toml')

    def tearDown(self):
        self.directory.cleanup()

    def scan(self, staged=False):
        output = io.StringIO()
        with patch.object(scanner, 'ROOT', self.root), patch.dict(os.environ, {'GITLEAKS_BIN': BINARY}), contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
            code = scanner.scan(staged=staged)
        return code, output.getvalue()

    def test_safe_example(self):
        (self.root / 'example.properties').write_text('catalog.warehouse=s3://BUCKET/warehouse\n')
        self.assertEqual(self.scan()[0], 0)

    def test_force_added_private_file_is_blocked(self):
        (self.root / '.gitignore').write_text('.env\n')
        (self.root / '.env').write_text('SYNTHETIC=not-a-credential\n')
        subprocess.run(['git', 'add', '-f', '.env'], cwd=self.root, check=True)
        code, output = self.scan(staged=True)
        self.assertEqual(code, 1)
        self.assertIn('Blocked private/generated path', output)

    def test_vendor_values_are_blocked_when_force_added(self):
        path = self.root / 'onehouse-values.yaml'
        path.write_text('onehouseConfig: {}\n')
        subprocess.run(['git', 'add', '-f', path.name], cwd=self.root, check=True)
        self.assertEqual(self.scan(staged=True)[0], 1)

    def test_force_added_local_repository_configuration_is_blocked(self):
        for name in ['gradle/local.gradle', 'infrastructure/eks/backend_override.tf', '.docker/config.json']:
            with self.subTest(path=name):
                path=self.root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text('synthetic-local-configuration\n')
                subprocess.run(['git', 'add', '-f', name], cwd=self.root, check=True)
                self.assertEqual(self.scan(staged=True)[0], 1)
                subprocess.run(['git', 'rm', '--cached', name], cwd=self.root, check=True, stdout=subprocess.DEVNULL)
                path.unlink()

    def test_staged_symlink_remains_blocked_after_worktree_replacement(self):
        path = self.root / 'external-config'
        path.symlink_to('/nonexistent/synthetic-private-config')
        subprocess.run(['git', 'add', path.name], cwd=self.root, check=True)
        path.unlink()
        path.write_text('safe=true\n')
        self.assertEqual(self.scan(staged=True)[0], 1)

    def test_staged_secret_is_detected_even_when_worktree_is_clean(self):
        # This is an invalid synthetic key marker, assembled to avoid seeding a secret in source.
        marker = '-----BEGIN ' + 'PRIVATE KEY-----'
        path = self.root / 'example.properties'
        path.write_text(marker + '\n' + 'synthetic-invalid-test-data\n' * 4 + '-----END ' + 'PRIVATE KEY-----\n')
        subprocess.run(['git', 'add', path.name], cwd=self.root, check=True)
        path.write_text('safe=true\n')
        self.assertEqual(self.scan()[0], 0)
        code, output = self.scan(staged=True)
        self.assertEqual(code, 1)
        self.assertIn('Potential secret', output)
        self.assertNotIn(marker, output)
        self.assertNotIn('synthetic-invalid-test-data', output)

    def test_compressed_export_is_scanned(self):
        marker = '-----BEGIN ' + 'PRIVATE KEY-----'
        (self.root / 'metrics.json.gz').write_bytes(gzip.compress((marker + '\n' + 'synthetic-invalid-test-data\n' * 4 + '-----END ' + 'PRIVATE KEY-----\n').encode()))
        code, output = self.scan()
        self.assertEqual(code, 1)
        self.assertIn('Potential secret', output)


if __name__ == '__main__':
    unittest.main()
