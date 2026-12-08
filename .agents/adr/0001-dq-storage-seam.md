# DQ Storage is one seam with four operations

Jobs, checks and trend metrics used to reach stored results through the storage manager's Slick tables, so every caller knew table mapping, how a window string parses and whether storage existed at all. We decided that everything in `checkita-core` reaches **DQ Storage** through four operations only (save a result set, load **Metric history**, migrate, close), with JDBC, Hive, File, in-memory and "no storage" as adapters behind it. One contract spec runs against the adapters, and the result pipeline can later be tested without Spark or a database.

## Considered Options

- **Push history into checks** (the Job asks each trend check what it needs, loads it, passes it in). Rejected: it makes checks pure but adds a "what do you need" step to every trend check and trend metric. Checks pull instead, through a **Metric history** handle already bound to one Job and reference date.
- **Keep `Option[storage]`**. Rejected: "no storage configured" is an adapter, so callers never unwrap. Trend metrics and trend checks are still skipped with a warning rather than reported with Error status, because turning skips into errors would change Job outcomes for anyone running without storage.
- **Move the API server's queries behind the seam**. Rejected: `APIJdbcStorageManager` in `checkita-api` deliberately stays outside. It subclasses the JDBC adapter and uses its tables directly, because its queries serve a different interface and exist only for JDBC.

## Consequences

- A **Record** is one reference date, not one stored row, so "last N records" means the same for TopN as for every other metric.
- A **History window** is parsed by one rule when the Job configuration is read; adapters receive it typed and never parse window strings.
- `DQContext` owns one DQ Storage for its lifetime and closes it in `stop()`.
