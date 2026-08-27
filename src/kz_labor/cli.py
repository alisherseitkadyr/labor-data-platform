"""Точка входа CLI. Команды добавляются в следующих фазах."""

import typer

app = typer.Typer(
    name="kz-labor",
    help="Kazakhstan labor market data platform",
    no_args_is_help=True,
    add_completion=False,
)


# Без callback'а или хотя бы одной команды Typer не может собрать click-группу
# и падает с RuntimeError уже на `--help`.
@app.callback()
def main() -> None:
    """Kazakhstan labor market data platform."""


if __name__ == "__main__":
    app()
