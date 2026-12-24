# About this build

This documentation was built on **2026-12-24 02:33 UTC** from commit d8703c6 on branch master, for **mongodol 0.1.17** (from pyproject.toml).

#### NOTE
Nothing suggests a mismatch: the tree was clean at the commit above, and the documented version is the one on PyPI.

## Source

|                     |                                          |
|---------------------|------------------------------------------|
| Commit              | d8703c60a9fccb91d669ae843c75fc830f1f894f |
| Branch              | master                                   |
| Tags at this commit | 0.1.17                                   |
| Working tree        | clean                                    |
| Remote              | https://github.com/i2mint/mongodol       |

## Continuous integration

|              |                                                                               |
|--------------|-------------------------------------------------------------------------------|
| Repository   | i2mint/mongodol                                                               |
| Run          | 51492113471                                                                   |
| Ref          | refs/heads/master                                                             |
| Event commit | 7ca72d35c4c486e417520d1269927005c2f18269 (in the history of the built commit) |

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

Latest release: 0.1.17, the same as the documented version.

## Reproduce

```bash
git clone https://github.com/i2mint/mongodol && cd mongodol
git checkout d8703c60a9fccb91d669ae843c75fc830f1f894f
pip install "epythet==0.2.32"
epythet quickstart . --ignore tests/ scrap/ examples/
```

The same data, for machines: build_info.json (schema version 1).
