# CLAUDE.md

Guidance for Claude Code in this repository: a fork of Apache AsterixDB that holds two research projects.

- **Baleen** (internal name PLAQUE): filters a query learns while it runs. This is the active project.
- **SmartRabbit**: interactive query processing. Separate project; do not bring it up unless the user does.

## Read first

**`plaque/STATE.md`** is the current state of Baleen: what is built, results, known defects, roadmap, terms,
working rules. Read it at the start of every Baleen session. It is shared with the Claude desktop Project and
wins over any stored memory. Update it together with each day's write-up.

`plaque/` is a worktree of the orphan branch `plaque-docs` and is ignored on this branch. Design notes and
results are committed there, never on the code branch.

## Rules

- Never `git add -A`; add files by name. Never track `plaque/` or `.claude/` on the code branch.
- Commit messages: short, no Co-Authored-By line. Commit or push only when the user asks.
- Never wipe node controller storage. The harness-based tests (`SqlppExecutionTest`, `OptimizerTest` and
  friends) clean the storage in `asterix-app/src/test/resources/cc.conf`, which is the benchmark data: do not
  run them without a separate test config and the user's OK. Plain JUnit unit tests are fine.
- Do not load native tables with `INSERT INTO ... SELECT` (it halts the server on this build); use
  `LOAD DATASET`.
- Before designing, read what the code already has and report it. Check optimizer rule firing order and
  interactions before changing a rule.
- A filter must not silently switch off in a common query shape; build the general case or ask first.
- Benchmarks: plan approved first, 6 runs per configuration including Baleen off, full query text recorded.

## Build

Build `hyracks-fullstack` first with `install`; `asterixdb/` resolves hyracks from `~/.m2`.

```bash
mvn -o -B install -DskipTests -Drat.skip=true -Dlicense.skip=true -Dcheckstyle.skip=true -Dmaven.gitcommitid.nativegit=true
```

- `-Drat.skip=true` is required (`-DskipRat` does nothing here).
- `-Dmaven.gitcommitid.nativegit=true` is needed because this tree is a git worktree.
- One changed module: add `-pl <module>`; about 20 s per module.
- Unit tests: surefire's JUnit provider is not in the offline `~/.m2`. Use
  `mvn -o test-compile dependency:build-classpath` and `java -cp ... org.junit.runner.JUnitCore <class>`.

## Benchmark server

One JVM, `org.apache.asterix.api.common.AsterixHyracksIntegrationUtil`, started from `asterixdb/asterix-app`
with `-Xmx64g -Dconf.path=../../../target/cc-bench.conf`. Query service: `http://localhost:19002/query/service`.

- It loads changed modules from the jars in `~/.m2`: stop it with `kill -TERM <pid>` before `mvn install`, after
  saving `/proc/<pid>/cmdline` to restart with the same command.
- Logs: `/scratch/asterixdb_eightynode/build_logs/`.
- Iceberg services (S3Mock, Nessie): `/scratch/asterixdb_eightynode/iceberg/start.sh`.

## Baleen code map

- Rules: `asterixdb/asterix-algebra/.../optimizer/rules/PlaqueRewriteRule.java` (matches the query shapes, adds
  tuple filters), `PlaquePageFilterRule.java` (attaches page / file skipping and row tests to scans)
- Runtime: `asterixdb/asterix-runtime/.../operators/plaque/`
- Native columnar filters: `asterixdb/asterix-column/.../filter/`
- Iceberg reader side: `asterixdb/asterix-external-data` (`PlaqueIcebergScanFilter`, `IcebergFileRecordReader`)
- Settings: `compiler.plaque.enabled`, `compiler.plaque.rowfilter`, `compiler.plaque.scanflush`

## Repository structure

- `hyracks-fullstack/`: execution engine (Hyracks) and algebraic optimizer (Algebricks)
- `asterixdb/`: SQL++ compiler, optimizer rules, runtime operators, server
- `duckdb/`: SSB experiments on DuckDB (SmartRabbit)

# SmartRabbit

## Running SmartRabbit Experiments

```bash
cd asterixdb/

# Load TPC-H data (requires dbgen output)
python3 load_tpch_datasets.py --sf 10 --base-path /scratch/dbgen-data/SF10

# Run experiments
python3 run_workflow.py --sfs 10 30 100 --runs 3 --queries q3 --nodes 204
# Optional: --interactive-only or --blocking-only
```

`SmartRabbitExecutor.py` is the core executor — it POSTs queries to the AsterixDB REST API at `http://localhost:19002/query/service` and collects timing/metrics. The `--nodes` flag is bookkeeping for which cluster config was used.

## Repository Structure

The repo root contains two Maven modules (defined in `pom.xml`):

- **`hyracks-fullstack/`** — Low-level query execution engine (Hyracks) and algebraic optimizer (Algebricks). Contains storage access methods (LSM B-Tree, R-Tree, inverted index), dataflow operators, and distributed cluster coordination (CC-NC architecture).
- **`asterixdb/`** — The AsterixDB database layer: SQL++ parser/compiler, metadata management, query optimization rules, runtime operators, and the server assembly.
- **`duckdb/`** — Comparative SSB (Star Schema Benchmark) experiments on DuckDB, including "grafting" (pre-computed projections) variants.

## SmartRabbit Architecture (Key Files)

The hybrid execution system works through these components:

**Configuration & Properties:**
- `asterixdb/asterix-common/.../config/SmartRabbitProperties.java` — Defines `HYBRID_EXECUTION_DIR` property
- `asterixdb/asterix-common/.../config/CompilerProperties.java` — `COMPILER_INTERACTIVE_MODE` and `COMPILER_BLOCKING_MODE` flags
- CC config key: `smartrabbit.hybrid_execution_dir` in `cc.conf` files

**Optimization Rules (plan generation):**
- `asterixdb/asterix-algebra/.../smartrabbit/InteractiveJoinRule.java` — Wraps joins with dual-plan (hash join + index nested-loop join)
- `asterixdb/asterix-algebra/.../smartrabbit/InteractiveSortRule.java` — Index-based alternative for ORDER BY/GROUP BY
- `asterixdb/asterix-algebra/.../base/SetExecutionModeForInteractiveModeRule.java` — Sets UNPARTITIONED mode for interactive results

**Plan Switch Operator:**
- `hyracks-fullstack/algebricks/.../operators/logical/PlanSwitchOperator.java` — Logical operator wrapping interactive (plan 0) and blocking (plan 1) alternatives

**Runtime Signaling (file-based IPC):**
- `hyracks-fullstack/hyracks/.../result/ResultWriterOperatorDescriptor.java` — In interactive mode: writes progressive results to `InteractiveAnswers`, tracks `InteractiveAnswerRate`, watches for `B2ISignal` to stop
- `hyracks-fullstack/hyracks/.../group/sort/ExternalSortGroupByRunMerger.java` — In blocking mode: sends `B2ISignal` when global group-by begins, waits for `I2BSignal` acknowledgment (up to 180s)
- `hyracks-fullstack/hyracks/.../util/SmartRabbitHybridExecutionDirResolver.java` — Resolves the shared directory for signal files

**Signal Protocol:** Blocking plan writes `B2ISignal` → Interactive plan writes `I2BSignal` + `InteractiveAnswerCount` → Blocking plan resumes with complete results. The switch is unidirectional (no switch back).

## Key Configuration

- `asterixdb/src/test/resources/cc-main.conf` — Local dev cluster config (buffer cache, partitions, hybrid execution dir)
- `asterixdb/asterix-server/src/main/opt/local/conf/cc.conf` — Production/deployment config
- `asterixdb/asterix-server/src/test/resources/NCServiceExecutionIT/cc.conf` — Integration test config (2 NCs)

## Maven Profiles

- `opt-modules` — Enables `asterix-opt` optimizer module (activated if `asterix-opt/pom.xml` exists)
- `slow-aql-tests` — Enables long-running test suites
- `python-udfs` — Enables Python UDF support
