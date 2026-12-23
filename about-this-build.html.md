# About this build

This documentation was built on **2026-12-23 15:54 UTC** from commit 0af4aeb on branch master, for **au 0.1.24** (from pyproject.toml).

#### NOTE
Nothing suggests a mismatch: the tree was clean at the commit above, and the documented version is the one on PyPI.

## Source

|                     |                                          |
|---------------------|------------------------------------------|
| Commit              | 0af4aebd3fc7df9959653fe3b84e8eafdbcda101 |
| Branch              | master                                   |
| Tags at this commit | 0.1.24                                   |
| Working tree        | clean                                    |
| Remote              | https://github.com/i2mint/au             |

## Continuous integration

|              |                                                                               |
|--------------|-------------------------------------------------------------------------------|
| Repository   | i2mint/au                                                                     |
| Run          | 51373965602                                                                   |
| Ref          | refs/heads/master                                                             |
| Event commit | dbb0de4a70911acf298305b91310353627884c7c (in the history of the built commit) |

## Tools

|          |         |
|----------|---------|
| epythet  | 0.2.28  |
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

Latest release: 0.1.24, the same as the documented version.

## Reproduce

```bash
git clone https://github.com/i2mint/au && cd au
git checkout 0af4aebd3fc7df9959653fe3b84e8eafdbcda101
pip install "epythet==0.2.28"
epythet quickstart . --ignore tests/ scrap/ examples/
```

The same data, for machines: build_info.json (schema version 1).
