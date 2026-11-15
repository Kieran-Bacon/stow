# Stow

Documentation can be found in [docs/index.md](docs/index.md)

Change log can be found here [docs/changelog.md](docs/changelog.md)

## Development

`uv sync` installs stow with every backend plus the test and docs tools.

## Running tests

```
uv run pytest
uv run pytest --cov --cov-report html
```

## Running docs

```
uv run zensical serve
```

## Publishing

```
uv build
uv publish
```
