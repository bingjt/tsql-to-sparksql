# T-SQL to Databricks SQL Conversion Agent

A Databricks notebook that uses Claude (via MLflow Deployments) to convert legacy T-SQL queries to Databricks-compatible ANSI SQL. Built to support large-scale migration of enterprise reporting from SQL Server to Databricks.

## What it does

Paste any T-SQL query into the input cell and run the notebook. The agent applies a comprehensive, rule-based system prompt and returns production-ready Databricks SQL — handling the full surface area of SQL Server to Databricks migration:

- **Table mapping** — rewrites legacy schema/table references to their modern equivalents
- **Redundant join elimination** — removes joins that are absorbed by consolidated views
- **Surrogate key replacement** — replaces `DIMID_*` integer surrogate keys with natural business keys
- **Syntax conversion** — `TOP N` → `LIMIT`, `NOLOCK` hints, `DECLARE`/`SET` blocks, backtick identifiers
- **Function conversion** — `ISNULL` → `COALESCE`, `LEN` → `LENGTH`, `GETDATE()` → `CURRENT_DATE()`, `CONVERT()` → `DATE_FORMAT()`/`CAST()`, string concatenation, and more
- **Process date handling** — converts `@ProcessDate` variables to proper `MAX(PROCESS_DATE)` subqueries or date-range partition filters depending on query intent
- **Status code conversion** — integer surrogate status codes → descriptive string values
- **Warning code restructuring** — wide boolean warning columns → normalized warning code joins
- **Data type conversion** — SQL Server types → Databricks equivalents
- **Join key mapping** — correct join conditions including `PROCESS_DATE` partition alignment
- **Employee lookup patterns** — context-aware routing between HR roster and transaction audit lookups

Flagged items that need human review are annotated with `-- ▲ VERIFY` comments inline.

## Structure

| File | Description |
|------|-------------|
| `tsql_to_databricks_converter.py` | Main notebook (4 cells: setup, system prompt, input, model call + output) |

## Requirements

- Databricks workspace with MLflow Deployments enabled
- A Claude model endpoint configured (notebook uses `databricks-claude-sonnet-4`)
- `mlflow` Python package (pre-installed in Databricks runtimes)

## Usage

1. Import `tsql_to_databricks_converter.py` into your Databricks workspace as a notebook
2. In Cell 3, replace the example query with your T-SQL
3. Run all cells
4. Converted SQL appears in Cell 4's output

The example query included in Cell 3 demonstrates the major conversion patterns: surrogate key replacement, redundant join elimination, `DECLARE` block removal, `PROCESS_DATE` filtering, and status code conversion.

## Design notes

The system prompt encodes 17 explicit conversion rules derived from migrating a large production reporting estate. Rules are ordered to avoid conflicts — table mapping runs before join elimination, surrogate key replacement runs before join key mapping.

The model call uses `temperature: 0.1` to maximize determinism. The output extraction handles multiple response shapes from the Databricks deployment client.

## Notes

Table and schema names in this notebook have been generalized for portfolio purposes. The conversion rules, patterns, and agent architecture reflect real-world migration work.
