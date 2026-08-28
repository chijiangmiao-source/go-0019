# Go Task Monitor portable pipeline checkpoint

This orphan-style metadata branch contains only a sanitized pipeline manifest.
It intentionally excludes local paths, runtime logs, model trajectories, credentials, cookies, and temporary artifacts.

Restore on another machine:

```bash
git clone --single-branch --branch pipeline-checkpoint https://github.com/chijiangmiao-source/go-0019.git checkpoint
node checkpoint/restore-portable-checkpoint.mjs ./restored-project
```

To restore directly into Go Task Monitor:

```bash
node scripts/import-pipeline-checkpoint.mjs https://github.com/chijiangmiao-source/go-0019.git
```

Job: pipeline-20260827080937-59652201
Project source: main@66a21a50e45ce6cf6f21e205db7cfbcbfb0dd6a1
Bug baselines: 10
