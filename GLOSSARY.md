# Checkita Data Quality

A framework that computes metrics over data sources and evaluates checks on those metrics, in batch and streaming Jobs.

## Language

### Storage and history

**DQ Storage**:
The place where a Job's results are kept between runs, so later runs can read them back.
_Avoid_: Results storage, storage database, history storage, history database

**Metric history**:
The past results of one metric within one Job, ordered by reference date and read from **DQ Storage**.
_Avoid_: Historical results

**History window**:
The slice of **Metric history** that a trend check or trend metric reads: either the last N **Records** or a duration back from the reference date, each with an optional offset.
_Avoid_: Window (alone), trend window

**Record**:
The result of one metric for one reference date. A metric that yields several values per run, such as TopN, still has one **Record** per reference date.
_Avoid_: Row
