@../AGENTS.md
One directory per backend per kind. A storage backend must contain `<component>.yaml.gotmpl` for every component with `uses: [storage]` (+ `spark-conf.properties`). Cloud backends use workload identity — no static keys (SeaweedFS is the only static-credential backend). New backend → `add-backend` skill.
