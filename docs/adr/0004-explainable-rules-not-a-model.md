# ADR 0004: Explainable rules combined with a noisy-OR, not a trained model

**Status:** accepted

## Context

Fraud teams need to say why a transaction was declined, to the analyst who reviews it and to the cardholder who calls in. They also need to change behaviour quickly when a new attack shows up, without retraining.

## Decision

Eight independent rules, each looking at one kind of evidence and returning a probability with a plain-English reason ("$899.00 online right after 4 probe charges"). They are combined with a noisy-OR:

```
score = 1 - (1 - p1)(1 - p2)...(1 - pn)
```

Two weak signals add up to a strong one, no pile of weak signals ever reaches certainty, and every alert carries its reasons, strongest first.

Every rule change is checked against labelled ground truth (`go run ./cmd/eval`), and `internal/eval` has regression tests that fail if precision or recall drops below the published numbers.

## Consequences

- At the default threshold: 91.1% precision and 64.3% recall, against 14.8% and 35.8% for "flag anything over $500". See `docs/eval.md`.
- Rules encode what is already known. A model trained on chargebacks would find patterns nobody thought of. The natural next step is to keep the rules as features and as the explanation layer, and learn the weights.
