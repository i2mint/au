# About this build

This documentation was built on **2026-12-23 15:00 UTC** from commit a390d50 on branch master, for **au 0.1.22** (from pyproject.toml).

#### NOTE
Nothing suggests a mismatch: the tree was clean at the commit above, and the documented version is the one on PyPI.

## Source

|                     |                                          |
|---------------------|------------------------------------------|
| Commit              | a390d503913149c2edb3ac743162c1b3253aec1c |
| Branch              | master                                   |
| Tags at this commit | 0.1.22                                   |
| Working tree        | clean                                    |
| Remote              | https://github.com/i2mint/au             |

## Continuous integration

|              |                                                                               |
|--------------|-------------------------------------------------------------------------------|
| Repository   | i2mint/au                                                                     |
| Run          | 51362063740                                                                   |
| Ref          | refs/heads/master                                                             |
| Event commit | 4cd34eb014385b20dd3158691d5bfa7c331496c3 (in the history of the built commit) |

## Tools

|          |         |
|----------|---------|
| epythet  | 0.2.26  |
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

Latest release: 0.1.22, the same as the documented version.

## Reproduce

```bash
git clone https://github.com/i2mint/au && cd au
git checkout a390d503913149c2edb3ac743162c1b3253aec1c
pip install "epythet==0.2.26"
epythet quickstart . --ignore tests/ scrap/ examples/
```

The same data, for machines: build_info.json (schema version 1).
