# About this build

This documentation was built on **2026-12-24 08:21 UTC** from commit 71a79fe on branch master, for **au 0.1.26** (from pyproject.toml).

#### WARNING
The documentation and the package may be misaligned:

- The documented version (0.1.26) is ahead of the latest release on PyPI (0.1.25): these docs describe unreleased code.

## Source

|                     |                                          |
|---------------------|------------------------------------------|
| Commit              | 71a79fe7608560bfac33e62b6163744347fcc4de |
| Branch              | master                                   |
| Tags at this commit | 0.1.26                                   |
| Working tree        | clean                                    |
| Remote              | https://github.com/i2mint/au             |

## Continuous integration

|              |                                                                               |
|--------------|-------------------------------------------------------------------------------|
| Repository   | i2mint/au                                                                     |
| Run          | 51544189054                                                                   |
| Ref          | refs/heads/master                                                             |
| Event commit | 30fddb56afb39dd899321495f8426318a36a4209 (in the history of the built commit) |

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

Latest release: 0.1.25, older than the documented version (0.1.26).

## Reproduce

```bash
git clone https://github.com/i2mint/au && cd au
git checkout 71a79fe7608560bfac33e62b6163744347fcc4de
pip install "epythet==0.2.32"
epythet quickstart . --ignore tests/ scrap/ examples/
```

The same data, for machines: build_info.json (schema version 1).
