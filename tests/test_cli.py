from importlib.metadata import version as pkg_version
from unittest.mock import patch

from dagtab_agent.cli import main


def test_cli_diagnose_invokes_client_diagnose():
    with patch("dagtab_agent.cli.diagnose") as mock_diag:
        rc = main(["diagnose"])
    assert rc == 0
    mock_diag.assert_called_once_with()


def test_cli_unknown_command_returns_nonzero():
    assert main(["nonexistent"]) != 0


def test_cli_version_prints_version_and_returns_zero(capsys):
    rc = main(["--version"])
    captured = capsys.readouterr()
    assert rc == 0
    assert "dagtab-agent" in captured.out
    assert pkg_version("dagtab-agent") in captured.out


def test_cli_no_args_returns_nonzero():
    assert main([]) != 0
