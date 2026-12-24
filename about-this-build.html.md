# About this build

This documentation was built on **2026-12-24 02:35 UTC** from commit 6336b87 on branch master, for **mongodol 0.1.17** (from pyproject.toml).

#### WARNING
The documentation and the package may be misaligned:

- The documented version (0.1.17) is behind the latest release on PyPI (0.1.18): `pip install mongodol` gives newer code than these docs describe.

## Source

|                     |                                          |
|---------------------|------------------------------------------|
| Commit              | 6336b870820ef8596bec957fcbfedd4610cbcf9c |
| Branch              | master                                   |
| Tags at this commit | none                                     |
| Working tree        | clean                                    |
| Remote              | https://github.com/i2mint/mongodol       |

## Continuous integration

|              |                                                                               |
|--------------|-------------------------------------------------------------------------------|
| Repository   | i2mint/mongodol                                                               |
| Run          | 51492527806                                                                   |
| Ref          | refs/heads/master                                                             |
| Event commit | 6336b870820ef8596bec957fcbfedd4610cbcf9c (in the history of the built commit) |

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

Latest release: 0.1.18, newer than the documented version (0.1.17).

## Reproduce

```bash
git clone https://github.com/i2mint/mongodol && cd mongodol
git checkout 6336b870820ef8596bec957fcbfedd4610cbcf9c
pip install "epythet==0.2.32"
epythet quickstart . --ignore tests/ scrap/ examples/
```

The same data, for machines: build_info.json (schema version 1).
