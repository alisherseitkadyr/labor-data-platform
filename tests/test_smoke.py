"""Каркас собран: пакет импортируется, CLI запускается."""

from typer.testing import CliRunner

import labor_market
from labor_market.cli import app

runner = CliRunner()


def test_package_has_version():
    assert labor_market.__version__


def test_cli_help_runs():
    result = runner.invoke(app, ["--help"])
    assert result.exit_code == 0, result.output
    assert "labor-market" in result.output


def test_ingest_command_is_registered():
    result = runner.invoke(app, ["ingest", "--help"])
    assert result.exit_code == 0, result.output
    assert "--date" in result.output


def test_cli_without_args_shows_help():
    result = runner.invoke(app, [])
    # no_args_is_help печатает help и выходит с кодом 2 — это поведение click.
    assert result.exit_code == 2
    assert "Usage: labor-market" in result.output
