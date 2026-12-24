# About this build

This documentation was built on **2026-12-24 08:43 UTC** from commit 8aabf1b on branch master, for **au 0.1.27** (from pyproject.toml).

#### NOTE
Nothing suggests a mismatch: the tree was clean at the commit above, and the documented version is the one on PyPI.

## Source

|                     |                                          |
|---------------------|------------------------------------------|
| Commit              | 8aabf1b0b6c9b2c892bb2cdeab6fdce85b669e35 |
| Branch              | master                                   |
| Tags at this commit | 0.1.27                                   |
| Working tree        | clean                                    |
| Remote              | https://github.com/i2mint/au             |

## Continuous integration

|              |                                                                               |
|--------------|-------------------------------------------------------------------------------|
| Repository   | i2mint/au                                                                     |
| Run          | 51547885337                                                                   |
| Ref          | refs/heads/master                                                             |
| Event commit | 1e89905a7cf30a42d5cd902796b300a79481955b (in the history of the built commit) |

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

Latest release: 0.1.27, the same as the documented version.

## Reproduce

```bash
git clone https://github.com/i2mint/au && cd au
git checkout 8aabf1b0b6c9b2c892bb2cdeab6fdce85b669e35
pip install "epythet==0.2.32"
epythet quickstart . --ignore tests/ scrap/ examples/
```

The same data, for machines: build_info.json (schema version 1).
