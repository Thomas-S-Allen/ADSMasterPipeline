# Master to Resource Extractor Producer Plan

## Goal

Add a manually invoked Master Pipeline producer that reads stored Fulltext
records, creates `adsmsg.ResourceExtractorRequestList` messages, and sends them
to the Resource Extractor `extract-resources` queue.

Scheduled scans, durable watermarks, response ingestion, Resource Extractor
state, and Classic output are intentionally outside this change.

## Dependency prerequisite

Before merge, pin the first released `adsputils` version containing commit
`f2f801cd4f7f98c829dcc7a5c48a83b4e378e7c5`. Confirm that it requires
`adsmsg==1.3.21`, run `pip check`, and verify that all four Resource Extractor
message wrappers import successfully. Do not use a Git dependency as the
permanent production solution.

## Implementation

1. Add explicit broker, task-name, and queue configuration. Keep the broker URL
   deployment-specific and use `extract-resources` as both queue and routing
   key.
2. Bulk-load only `scix_id`, `bibcode`, `fulltext`, and `fulltext_updated`, then
   preserve requested order while building one request list per CLI batch.
3. Map `body`, `das`, acknowledgments, and AAS data links from Fulltext. Use the
   British `acknowledgements` spelling preferentially and accept the US spelling
   as a fallback.
4. Set each source version to `fulltext_updated:<UTC ISO-8601>Z` and set entry
   and list statuses to `updated`.
5. Reject the complete batch before publication when a record, identity,
   Fulltext object, source version, or mapped field is invalid.
6. Publish with a dedicated Kombu connection and Celery `send_task()` call using
   the exact task name, one positional message argument, no task keyword
   arguments, serializer `adsmsg`, and explicit queue and routing key.
7. Add `run.py --extract-resources`, reusing `--bibcodes`, `--filename`, and
   `--batch_size`. Require exactly one input source, report each task ID and
   submitted count, and exit nonzero on validation or publication failure.
8. Never log source text, decoded Fulltext, or complete request messages.

## Verification

- Unit-test field mapping, acknowledgment spelling, null values, identifiers,
  source versions, statuses, ordering, duplicates, validation, routing, and an
  `adsmsg` serialization round trip.
- Test CLI input normalization, batching, task IDs, counts, and invalid input.
- Run the focused tests, full test suite, and `pip check` after the dependency
  release is available.
- In the ingest test environment, seed `2026AJ....171..191M` from the Resource
  Extractor fixture and confirm two expected resources, correct routing and
  source version, and no source-text leakage in either service's logs.
