## Summary

Briefly describe what this PR changes and why.

## Related Issues

Closes #

## Changes

- ...

## Verification

Check all that apply and note any relevant commands or test output:

- [ ] `make depcheck` (DDD dependency direction check)
- [ ] Go unit/race tests (`cd server && go test -race ./...`, `cd sdk/go && go test -race ./...`)
- [ ] Integration tests (`make infra-up && make ci`)
- [ ] Web UI (`make web`)
- [ ] Java SDK (`make java`)
- [ ] Python SDK (`make python`)
- [ ] End-to-end (`make e2e`)
- [ ] Documentation updated (`docs/`, README, config examples) if applicable

## Checklist

- [ ] No secrets, tokens, or local build artifacts committed
- [ ] Protocol/SDK changes include conformance test vectors (`sdk/testdata/protocol/serialization.json`)
- [ ] DDL changes keep `server/migrations/` and `docs/ddl/` in sync
