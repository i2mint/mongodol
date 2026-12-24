# About this build

This documentation was built on **2026-12-24 06:12 UTC** from commit d2c20d0 on branch master, for **mongodol 0.1.19** (from pyproject.toml).

#### WARNING
The documentation and the package may be misaligned:

- The documented version (0.1.19) is ahead of the latest release on PyPI (0.1.18): these docs describe unreleased code.

## Source

|                     |                                          |
|---------------------|------------------------------------------|
| Commit              | d2c20d06f50a565ed577b9dc6098d1d2a6c362e5 |
| Branch              | master                                   |
| Tags at this commit | 0.1.19                                   |
| Working tree        | clean                                    |
| Remote              | https://github.com/i2mint/mongodol       |

## Continuous integration

|              |                                                                               |
|--------------|-------------------------------------------------------------------------------|
| Repository   | i2mint/mongodol                                                               |
| Run          | 51524059360                                                                   |
| Ref          | refs/heads/master                                                             |
| Event commit | 640cc547589e4f8c7e75922b731c826784f0376b (in the history of the built commit) |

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

Latest release: 0.1.18, older than the documented version (0.1.19).

## Reproduce

```bash
git clone https://github.com/i2mint/mongodol && cd mongodol
git checkout d2c20d06f50a565ed577b9dc6098d1d2a6c362e5
pip install "epythet==0.2.32"
epythet quickstart . --ignore tests/ scrap/ examples/
```

The same data, for machines: build_info.json (schema version 1).
