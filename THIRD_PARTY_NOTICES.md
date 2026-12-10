# Third-party source notices

## Alembic generic migration scaffolding

The following files contain or were adapted from Alembic’s generic single-database templates:

- [alembic.ini](alembic.ini) and [migrations/env.py](migrations/env.py)
- [migrations/README](migrations/README) and [migrations/script.py.mako](migrations/script.py.mako)
- The generated scaffolding portions of [the initial jobs migration](migrations/versions/f0c54f3ad450_create_jobs_table.py)

Alembic’s MIT copyright and permission notice applies to that material. [Full MIT license text supplied with Alembic](licenses/ALEMBIC-MIT.txt) · [Upstream Alembic source and license](https://github.com/sqlalchemy/alembic/blob/main/LICENSE)

## Python distributions

`uv.lock` records the versions and platform markers for runtime, optional, and development dependencies. Their upstream terms are listed below.

| Upstream terms | Distributions |
| --- | --- |
| MIT | Alembic, annotated-doc, annotated-types, AnyIO, FastAPI, h11, httptools, iniconfig, jmespath, Mako, pluggy, Pydantic, pydantic-core, pydantic-settings, pytest, PyYAML, six, SQLAlchemy, typing-inspection, urllib3, watchfiles |
| Apache-2.0 | Boto3, botocore, OpenTelemetry API, SDK and semantic conventions, s3transfer, tzdata |
| BSD-3-Clause | Click, Colorama, httpcore, HTTPX, idna, MarkupSafe, python-dotenv, Starlette, Uvicorn, websockets |
| BSD-2-Clause | Pygments |
| MIT AND PSF-2.0 | greenlet |
| PSF-2.0 | typing-extensions |
| Apache-2.0 OR BSD-2-Clause | packaging |
| Apache-2.0 AND BSD-2-Clause | prometheus-client |
| MIT OR Apache-2.0 | uvloop |
| LGPL-3.0-only | psycopg, psycopg-binary |
| MPL-2.0 | certifi |
| BSD-3-Clause and dual-licensed portions | python-dateutil. See its upstream license file for BSD-3-Clause and Apache-2.0 terms. |

`psycopg-binary` includes native libraries that vary by platform. Before distributing a binary or container, review the actual wheel and OS packages, include the applicable upstream license and notice files, and meet any corresponding source and relinking obligations. [Psycopg binary release metadata](https://pypi.org/project/psycopg-binary/3.3.6/)

## External tools and images

- [uv and uv_build](https://github.com/astral-sh/uv) use MIT or Apache-2.0 terms.
- [Terraform 1.17.2](https://github.com/hashicorp/terraform/blob/v1.17.2/LICENSE) uses Business Source License 1.1. The [AWS provider 6.74.0](https://github.com/hashicorp/terraform-provider-aws/blob/v6.74.0/LICENSE) uses MPL-2.0. Both are obtained separately from upstream.
- [Kubernetes](https://github.com/kubernetes/kubernetes), [kind](https://github.com/kubernetes-sigs/kind), [Helm](https://github.com/helm/helm), [ElasticMQ](https://github.com/softwaremill/elasticmq), and [Prometheus](https://github.com/prometheus/prometheus) use Apache-2.0.
- The upstream Python and PostgreSQL container bases include OS packages with their own licenses. The workflows obtain GitHub Actions from the upstream revisions pinned in `.github/workflows/`.
- Obtain Amazon RDS trust roots separately from AWS for the optional private overlay. [Certificate acquisition and verification](infra/terraform/demo/README.md#prepare-the-rds-trust-bundle)

See [Licensing and distribution](docs/licensing.md) for the terms governing project-owned material and the scope of the source export.
