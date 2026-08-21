# Roadmap

This is a forward-looking task list. The items below are planned work, not
currently supported public interfaces.

## Planned work

- [ ] **Track data sources explicitly in the DAG**  
  Add `RawSource` domain objects so every computation can identify and carry
  the raw data sources it depends on.

- [ ] **Add stateful feature/target computation and backtesting**  
  Implement stateful in-memory (“on-hand”) computation for features and
  targets, together with backtesting, while keeping data sources separated
  within a single execution cycle.

- [ ] **Support additional temporal-expression context schemas**  
  Introduce alternative context schemas for temporal expressions without
  weakening explicit temporal bounds, dependency validation, or leakage
  controls.
