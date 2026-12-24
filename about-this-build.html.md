# About this build

This documentation was built on **2026-12-24 08:16 UTC** from commit 6a07de8 on branch master, for **au 0.1.25** (from pyproject.toml).

#### NOTE
Nothing suggests a mismatch: the tree was clean at the commit above, and the documented version is the one on PyPI.

## Source

|                     |                                          |
|---------------------|------------------------------------------|
| Commit              | 6a07de879045743066fdf5d899ebe1354088d2b2 |
| Branch              | master                                   |
| Tags at this commit | 0.1.25                                   |
| Working tree        | clean                                    |
| Remote              | https://github.com/i2mint/au             |

## Continuous integration

|              |                                                                               |
|--------------|-------------------------------------------------------------------------------|
| Repository   | i2mint/au                                                                     |
| Run          | 51543389399                                                                   |
| Ref          | refs/heads/master                                                             |
| Event commit | 40d6e6588b3668210d4f9b576f07ad2713f3a2db (in the history of the built commit) |

## Tools

|          |         |
|----------|---------|
| epythet  | 0.2.32  |
| Sphinx   | 9.1.1   |
| docutils | 0.22.4  |
| Python   | 3.12.16 |

## Configuration as resolved

|               |                             |
|---------------|-----------------------------|
| theme         | auto (Sphinx theme shibuya) |
| accent        | #92323d                     |
| api_generator | autosummary                 |
| ignore        | tests/, scrap/, examples/   |
| agent_outputs | true                        |
| aggregates    | md                          |
| ai_artifacts  | true                        |

## Package on PyPI

Latest release: 0.1.25, the same as the documented version.

## Reproduce

```bash
git clone https://github.com/i2mint/au && cd au
git checkout 6a07de879045743066fdf5d899ebe1354088d2b2
pip install "epythet==0.2.32"
epythet quickstart . --ignore tests/ scrap/ examples/
```

The same data, for machines: build_info.json (schema version 1).
