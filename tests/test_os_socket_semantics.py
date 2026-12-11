import unittest

from socket_activation_fd_ownership.os_lab import run_os_socket_lab


class OsSocketSemanticsTests(unittest.TestCase):
    def test_real_linux_socket_lab_passes(self) -> None:
        report = run_os_socket_lab()
        self.assertTrue(report["passed"], msg=str(report["checks"]))
        self.assertEqual(report["checkCount"], 4)


if __name__ == "__main__":
    unittest.main()
