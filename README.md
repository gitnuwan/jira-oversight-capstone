# Jira requirements-change extraction and sampling script

This repository holds `extract_jira_sample.py` (version 6), the script used in an MBA capstone study of human oversight lapses in requirements change and scope control. It does two things:

1. **Measures the population.** It reads every requirement-type issue in five repositories of the Public Jira Dataset and turns each change history into measures of scope change and traces of oversight.
2. **Draws the samples.** It draws a reproducible, stratified purposive sample of information-rich issues and exports each one as a readable case record.

The script **does not code or interpret** any issue. Keyword lists in the script only flag where to look when reading a case; they are never treated as codes. All coding and theme development were done by the researcher, outside this script.

## Data

The script needs the [Public Jira Dataset](https://doi.org/10.5281/zenodo.15719919) (Montgomery, Lüders and Maalej), restored into a local MongoDB from its dump. The dataset is not included here; it is available under its own licence from Zenodo.

Repositories analysed: Apache, Red Hat, MongoDB, Qt and Spring.
Issue types analysed: Story, User Story, New Feature, Feature, Feature Request, Improvement, Enhancement, Epic and Requirement. Bugs, Suggestions and Wishes are excluded.

## Requirements

- Python [3.x]
- pymongo (`pip install pymongo`)
- A local MongoDB holding the restored dataset

## Usage

```bash
# Check the database, collections and field names first
python extract_jira_sample.py --inspect

# Quick test run on 2,000 issues per repository
python extract_jira_sample.py --limit 2000

# Pilot sample (150 issues, 30 per repository)
python extract_jira_sample.py --per-repo 30 --seed 42

# Final sample (150 issues, 30 per repository, pilot issues excluded)
python extract_jira_sample.py --per-repo 30 --seed 2026 --exclude [pilot_coding_sheet].csv
```

A full run takes roughly 30–90 minutes, depending on the machine.

## Main settings

| Measure | Definition | Option |
|---|---|---|
| Recorded reason | At least one human, non-boilerplate comment within ±72 hours of the change | `--window-hours 72` |
| Bot comment | Matches a listed pattern for CI systems, git hooks, triage robots and migration notices; excluded from all discussion measures | `BOT_RX` |
| Boilerplate | The same text by the same author in one 10-minute slot on 10 or more issues | `--bulk-min 10` |
| Change episode | Consecutive scope changes by the same person within 60 minutes | fixed |
| Bulk change | The same change by the same person on 10 or more issues within one 10-minute slot | `--bulk-min 10` |
| Administrative noise | Moves between backlog placeholders, scheduling from a placeholder to a release, sub-task conversions, changes reversed within 60 minutes, changes more than a day after closure (except rejection); counted separately and excluded | fixed |
| Information-rich issue | At least one scope change and at least 3 comments | `--min-comments 3` |
| Deviant case | Three or more change episodes with no human comment in any window | fixed |
| Deviant share of sample | 20% of each repository's sample, drawn first | `--deviant-share 0.2` |

Sampling is seeded, so the same database, settings and seed give the same sample.

## Outputs

Written to the folder given by `--out` (default `jira_analysis`):

| File | Content |
|---|---|
| `1_population_summary.csv` | Descriptive statistics per repository |
| `2_candidate_issues.csv` | One row per requirement-type issue with its measures |
| `3_sample_coding_sheet.csv` | The sampled issues, with empty code columns (not used in the study) |
| `4_sample_cases.md` / `4_sample_cases.jsonl` | Chronological case records: description, changes, comments |
| `5_sampling_log.txt` | Criteria, counts, pool sizes and seed |

## Notes

- The script's comments refer to "directed content analysis" and "a-priori code columns". They predate the study's final method, a thematic analysis carried out in a separate workbook. The code columns were exported empty and never used.
- The script was developed with AI assistance and checked by the researcher against diagnostic output from the real data.

## Citation

Data: Montgomery, L., Lüders, C. and Maalej, W. (2022) 'An alternative issue tracking dataset of public Jira repositories', *Proceedings of the 19th International Conference on Mining Software Repositories (MSR '22)*. ACM, pp. 73–77.

## Licence

[MIT, or "All rights reserved"]
