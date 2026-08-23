# Runbook: policy engine

Authoring, testing, and rolling back authorization policies with
`impost admin policy`. As of v1 the policy subsystem is a **foundation only**:
it is disabled by default and not yet enforced at any call site, so the
commands below manage policy *data* without changing runtime behaviour. The
enforcement rollout (steps 4–5 of the design) is what makes a stored policy
actually gate an action.

Cross-references:
[Architecture §10](../architecture.md#10-policy-engine) ·
[Policy design](../superpowers/design/4.4-policy-engine.md) ·
[Action registry](../architecture.md#101-core-types-srcimpostpolicyprotocolpy).

## What a policy is

A policy is one row in the `policies` table: a `name`, an `engine`
(`impost-rules` today), an `enabled` flag, and an opaque `source` text that
only the named engine parses. Every write is snapshotted into
`policy_revisions` (append-only, retained across deletes) so the audit trail
outlives the policy.

The built-in `impost-rules` engine parses a small YAML/JSON schema:

```yaml
effect: forbid                    # permit | forbid
actions: ["tool:invoke"]          # "*" allowed
resources: { type: tool, ids: ["transfer_funds"] }   # ids optional
when:                             # AND across conditions
  - { attr: tool.capability, op: in, value: [WRITE_PRIVATE, EXFILTRATION] }
  - { attr: principal.claims.role, op: ne, value: admin }
```

Evaluation is deny-overrides: any matching `forbid` denies, else any matching
`permit` allows, else the configured `default_effect`. A missing attribute
makes positive operators (`eq`, `in`, …) false and negative operators (`ne`,
`not_in`) true — so `role ne admin` fires for a principal with no `role`
claim at all.

## Authoring

Write the policy to a file, then create it:

```bash
impost admin policy create --name deny-tools --file policy.yaml
```

`create` validates the source against the engine **before** writing, so a
typo (unknown action, unknown operator, malformed YAML) fails here rather
than silently never matching. `--engine` selects the evaluating engine
(default `impost-rules`); `--disabled` creates it in a disabled state.

Validate a file offline (no database needed — safe for CI / pre-commit):

```bash
impost admin policy validate --file policy.yaml
```

## Inspecting

```bash
impost admin policy list                 # enabled policies only
impost admin policy list --all           # include disabled
impost admin policy show deny-tools      # metadata + source
impost admin policy history deny-tools   # revision trail (who/when/what)
```

## Testing a decision

`test` evaluates a hypothetical request against the **live** policy set and
reports *which* policy decided — not just the effect. This is what separates
an authorable system from trial and error:

```bash
impost admin policy test \
  --action tool:invoke --resource-type tool --resource-id transfer_funds \
  --principal-sub u1 --dsn "$IMPOST_DSN"
```

`--claims '{"role": "admin"}'` supplies extra principal claims and
`--attributes '{"tool": {...}}'` supplies the attribute bag. Match
`--default-effect` to your `impost.yaml` (`allow` or `deny`).

## Updating, enabling, disabling, deleting

```bash
impost admin policy update deny-tools --file new-policy.yaml
impost admin policy disable deny-tools   # stop applying without deleting
impost admin policy enable deny-tools
impost admin policy delete deny-tools    # history is retained
```

`update` validates the replacement source before writing and appends a
revision. `disable`/`enable` also append a revision (`change="disabled"` /
`"enabled"`).

## Rolling back

`rollback` restores a policy's source from an earlier revision. It is
recorded as a **new** revision rather than by rewinding history — the audit
trail is append-only, so a rollback is itself an auditable event:

```bash
impost admin policy history deny-tools    # find the revision number
impost admin policy rollback deny-tools --to 1
```

## Recovery: you locked yourself out

The policy CLI is deliberately **not** policy-gated (D8). If a bad rule
denies everything, repair it with the DSN you already hold — no policy can
block this path:

```bash
impost admin policy disable deny-tools --dsn "$IMPOST_DSN"
# or
impost admin policy rollback deny-tools --to 1 --dsn "$IMPOST_DSN"
```

## Configuration

The `policy:` section of `impost.yaml` selects the engine and the
closed/open-world default. Omit it entirely to keep pre-4.4 behaviour:

```yaml
policy:
  enabled: false            # opt-in; default preserves current behaviour
  engine: impost-rules
  default_effect: allow     # | deny
  refresh_interval_s: 60
```

`default_effect: allow` makes policy a pure restriction layer — an empty
policy set changes nothing, and you add `forbid` rules incrementally.
`default_effect: deny` is closed-world: nothing is permitted unless a
`permit` rule matches. As of v1, `enabled` has no runtime effect because
enforcement is not yet wired in.
