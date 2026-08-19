# Factor Harness Skills

Each subdirectory contains one strict `skill.json` manifest. Skills provide versioned research
guidance, model-side tool allowlists, and required capability declarations. They do not execute
code, read data, or authorize tools; the Rust Agent Gateway remains the only execution authority.

Load and freeze Skills before starting a model-backed Research Run:

```python
from factor_harness import SkillRegistry

registry = SkillRegistry.from_directory("../skills")
skill_snapshot = registry.snapshot(["price-momentum@1.0.0"])
```

Changing any manifest content changes its Rust-owned canonical content hash. Reusing the same
`name@version` with different content is rejected by `SkillRegistry`.
