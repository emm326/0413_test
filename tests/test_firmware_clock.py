"""Execute the native Si5351 profile, timing, and startup regression."""
import shutil
import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class FirmwareClockTests(unittest.TestCase):
    def test_si5351_profile_and_clock_measurement(self):
        compiler = shutil.which("g++")
        if not compiler:
            self.skipTest("g++ is required to execute native firmware regression tests")
        output = ROOT / "tmp" / "firmware_clock_tests"
        output.mkdir(parents=True, exist_ok=True)
        executable = output / "clock_tests.exe"
        command = [
            compiler,
            "-std=c++17",
            "-Wall",
            "-Wextra",
            "-Werror",
            "-DAPP_CLOCK_SI5351=1",
            "-DAPP_DEVICE_ID_VALUE=1003",
            "-I" + str(ROOT / "tests/firmware_clock_support"),
            "-I" + str(ROOT / "tests/firmware_support"),
            "-I" + str(ROOT / "firmware"),
            "-I" + str(ROOT / "firmware/common"),
            str(ROOT / "tests/firmware_clock_test.cpp"),
            str(ROOT / "firmware/common/clock/ClockMeasurement.cpp"),
            str(ROOT / "firmware/common/clock/Si5351.cpp"),
            "-o",
            str(executable),
        ]
        built = subprocess.run(command, cwd=ROOT, capture_output=True, text=True)
        self.assertEqual(built.returncode, 0, built.stdout + built.stderr)
        result = subprocess.run([str(executable)], cwd=ROOT, capture_output=True, text=True)
        (output / "result.log").write_text(result.stdout + result.stderr, encoding="utf-8")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main()
