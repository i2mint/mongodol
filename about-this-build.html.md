# About this build

This documentation was built on **2026-12-24 06:20 UTC** from commit 3e08d03 on branch master, for **mongodol 0.1.20** (from pyproject.toml).

#### WARNING
The documentation and the package may be misaligned:

- The documented version (0.1.20) is ahead of the latest release on PyPI (0.1.19): these docs describe unreleased code.

## Source

|                     |                                          |
|---------------------|------------------------------------------|
| Commit              | 3e08d036019ee91a0a46d3edf7d376083100b7bb |
| Branch              | master                                   |
| Tags at this commit | none                                     |
| Working tree        | clean                                    |
| Remote              | https://github.com/i2mint/mongodol       |

## Continuous integration

|              |                                                                               |
|--------------|-------------------------------------------------------------------------------|
| Repository   | i2mint/mongodol                                                               |
| Run          | 51525323379                                                                   |
| Ref          | refs/heads/master                                                             |
| Event commit | 13507d8e457ffd84877b20e5b2d38c139372756c (in the history of the built commit) |

## Tools

|          |         |
|----------|---------|
| epythet  | 0.2.32  |
| Sphinx   | 9.1.1   |
| docutils | 0.22.4  |
| Python   | 3.12.16 |

## Configuration as resolved

|               |                                         |
|---------------|-----------------------------------------|
| theme         | auto (Sphinx theme pydata_sphinx_theme) |
| accent        | #8f3254                                 |
| api_generator | autosummary                             |
| ignore        | tests/, scrap/, examples/               |
| agent_outputs | true                                    |
| aggregates    | md                                      |
| ai_artifacts  | true                                    |

## Package on PyPI

Latest release: 0.1.19, older than the documented version (0.1.20).

## Reproduce

```bash
git clone https://github.com/i2mint/mongodol && cd mongodol
git checkout 3e08d036019ee91a0a46d3edf7d376083100b7bb
pip install "epythet==0.2.32"
epythet quickstart . --ignore tests/ scrap/ examples/
```

The same data, for machines: build_info.json (schema version 1).
