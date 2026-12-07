# Web server

This is a simple proxy that serves static content from the access-restricted per-dataset [`web` buckets](https://github.com/populationgenomics/team-docs/tree/main/storage_policies#web-gscpg-dataset-maintest-web).

It's deployed to development on merge to `dev` ([workflow](../../.github/workflows/deploy_web_dev.yaml)), and to production by manually triggering the [production workflow](../../.github/workflows/deploy_web_prod.yaml) on `main`.
