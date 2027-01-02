from hashlib import sha256
import io
import json
from pathlib import Path
import shutil
import tarfile
import tempfile
import unittest

from experiments import prepare_weather, weather_benchmark as bench


@unittest.skipUnless(shutil.which("clang++"), "weather research probe requires clang++")
class WeatherTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        directory = tempfile.TemporaryDirectory()
        cls.addClassCleanup(directory.cleanup)
        cls.root = Path(directory.name).resolve()
        bench.init_worker(bench.compile_kernel(cls.root))
        cls.inputs = cls.root / "inputs"
        prefix = b"ACW00011604202402"
        missing = b"-9999   "
        cls.raw = (prefix + b"TMIN" + b"  -12  X" + b"  250 QX" + b"    3  X" + missing * 28 + b"\n"
                   + prefix + b"PRCP" + missing * 30 + b"    0  X" + b"\n")
        source = cls.root / "sample.tar.gz"
        with tarfile.open(source, "w:gz") as archive:
            entry = tarfile.TarInfo("test.dly")
            entry.size = len(cls.raw)
            archive.addfile(entry, io.BytesIO(cls.raw))
        prepare_weather.prepare(source, cls.inputs, 2)

    def test_json_whole_and_slices(self):
        data = (self.inputs / "weather.json").read_bytes()
        self.assertEqual(len(data), 640)
        self.assertEqual(len(json.loads(data)), 2)
        self.assertEqual(bench.decode_json(data, True, True), self.raw)
        self.assertEqual(bench.decode_json(data[:320], True, False), self.raw[:270])
        self.assertEqual(bench.decode_json(data[320:], False, True), self.raw[270:])
        with self.assertRaises(ValueError):
            bench.decode_json(data[:-2] + b",\n", True, True)

    def test_text_and_bad_delimiter(self):
        data = (self.inputs / "weather.txt").read_bytes()
        self.assertEqual(len(data), 640)
        self.assertEqual(bench.decode_text(data), self.raw)
        with self.assertRaises(ValueError):
            bench.decode_text(data.replace(b"year=", b"date="))
        with self.assertRaises(ValueError):
            bench.decode_text(data[:-1])

    def test_expected_daily_statistics(self):
        for name in ("weather.json", "weather.txt"):
            info, groups = bench.scan(self.inputs / name, 0, 2, sha256(self.raw).hexdigest())
            self.assertEqual(info["rows"], 2)
            self.assertEqual(groups, {"TMIN": [1, 28, 1, 2, -9], "PRCP": [1, 30, 0, 1, 0]})
        with self.assertRaises(ValueError):
            bench.reduce_rows(bytearray(self.raw.replace(b"  -12", b"  a12")))

    def test_same_size_corruption_and_reordering(self):
        for name in ("weather.json", "weather.txt"):
            path = self.root / name
            path.write_bytes((self.inputs / name).read_bytes().replace(b"  -12", b"  -13"))
            with self.assertRaisesRegex(ValueError, "content or order"):
                bench.scan(path, 0, 2, sha256(self.raw).hexdigest())
        with self.assertRaisesRegex(ValueError, "content or order"):
            bench.scan(self.inputs / "weather.txt", 0, 2, sha256(self.raw[270:] + self.raw[:270]).hexdigest())
