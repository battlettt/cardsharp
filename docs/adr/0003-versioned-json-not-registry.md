# ADR 0003: Versioned JSON with an upgrade-on-read decoder, not a schema registry (yet)

**Status:** accepted

## Context

The first transaction format (v1) carried the amount as a float of dollars. Floats cannot represent most decimal amounts exactly, so `0.1 + 0.2` arrives as `0.30000000000000004`. v2 carries integer cents and an explicit channel. Old terminals keep sending v1 for a while after v2 ships, so both have to work at the same time.

## Decision

Every message carries `"v"`. One function, `txn.Decode`, reads any supported version and returns a validated v2 value, rounding v1 dollars to the nearest cent. Every service decodes through it. An unknown version is a decode error, which sends the record to the dead-letter topic instead of crashing the scorer.

The simulator sends 3% of its traffic as v1 so the upgrade path runs under real load, not only in tests.

## Why not Avro or Protobuf with a schema registry

A registry enforces compatibility at produce time, which is better. It is also another service, another client library, and a serialization step that hides the payload from `rpk topic consume`. With two versions and one team, the decoder plus its table-driven tests are enough. The time to switch is the first time a second team produces to `cardsharp.txns`, or the first time someone wants to remove a field.
