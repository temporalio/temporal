# Time Skipping

## Visibility search attributes

Writing these attributes requires a visibility schema that supports `TemporalTimeSkippingState` and `history.timeSkippingSearchAttributesEnabled` set to `true`. This setting defaults to `false`; enabling workflow time skipping alone does not populate these attributes.

These predefined Boolean search attributes are available through both the Temporal CLI and tdbg:

- `TemporalTimeSkippingEnabled`: whether time skipping is currently enabled for the workflow. If it was enabled and is later disabled, either manually or automatically, this value becomes `false`.
- `TemporalTimeSkippingHasSkippedDuration`: the workflow has a positive accumulated skipped duration, including inherited skipped time. This means the workflow uses a virtual clock ahead of wall-clock time, even if time skipping has since been disabled.

These two Boolean fields support filtering, including `>`, `<`, `>=`, and `<=` comparisons with `false < true`, but cannot be used in `ORDER BY`. Queries can still sort by other supported fields, for example `TemporalTimeSkippingEnabled = true ORDER BY StartTime DESC`.

Use Boolean conditions in `--query`. Both clients send the query to the server, which handles these fields; no client-specific flags or custom search attribute registration are required.

### Temporal CLI

List workflows that have skipped time and now have time skipping disabled:

```bash
temporal --namespace my-namespace workflow list \
  --query 'TemporalTimeSkippingEnabled = false AND TemporalTimeSkippingHasSkippedDuration = true'
```

Delete workflows that have skipped time:

```bash
temporal --namespace my-namespace workflow delete \
  --query 'TemporalTimeSkippingHasSkippedDuration = true' \
  --reason 'Delete workflows that skipped time'
```

Terminate workflows with time skipping enabled:

```bash
temporal --namespace my-namespace workflow terminate \
  --query 'TemporalTimeSkippingEnabled = true' \
  --reason 'Terminate workflows with time skipping enabled'
```

The Boolean attributes are also returned in workflow visibility search attributes. Use `--output json` to inspect them.

### tdbg

Use the admin visibility commands to list workflows that have skipped time or count workflows with time skipping enabled:

```bash
tdbg --namespace my-namespace visibility list \
  --query 'TemporalTimeSkippingHasSkippedDuration = true'

tdbg --namespace my-namespace visibility count \
  --query 'TemporalTimeSkippingEnabled = true'
```

### Missing values and refresh timing

Workflows without time-skipping information have neither attribute. They do not match `= false`; use `TemporalTimeSkippingEnabled IS NULL` to find them. Both clients support this condition.

Values refresh at workflow start, enabled-state changes, the first transition from zero to positive accumulated skipped duration, workflow close, and other visibility writes. Subsequent skips do not trigger extra visibility writes because `TemporalTimeSkippingHasSkippedDuration` remains `true`. Visibility updates are asynchronous.
