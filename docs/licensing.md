# Licensing and distribution

Copyright © 2026 Kanishka Abeygunawardena. All rights reserved for project-owned material.

The project-owned source code, documentation, and diagrams are available for portfolio review. Rights under applicable law and the hosting platform’s terms remain available. For reuse beyond those rights, obtain written permission from the copyright holder. [GitHub licensing guidance](https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/customizing-your-repository/licensing-a-repository)

Third-party materials remain subject to their own licenses and notices. The project’s rights reservation leaves those permissions intact, including the MIT terms for Alembic scaffolding. Keep the applicable third-party notices with any permitted redistribution. [Third-party notices](../THIRD_PARTY_NOTICES.md)

## Source and build inputs

| Component | Review status |
| --- | --- |
| Alembic migration scaffolding | The source includes Alembic generic configuration, environment, and revision templates, with project-specific changes in the configuration and environment. The upstream MIT copyright and permission notice is included verbatim. [Source attribution and license](../THIRD_PARTY_NOTICES.md) |
| AWS RDS trust bundle | The source export excludes the certificates. For a separately approved private overlay build, the operator downloads the three roots directly from AWS and verifies each DER fingerprint and the combined PEM checksum. Keep that overlay outside public distribution. [Certificate acquisition](../infra/terraform/demo/README.md#prepare-the-rds-trust-bundle) |
| Python dependencies | `uv.lock` pins the versions. [Third-party notices](../THIRD_PARTY_NOTICES.md#python-distributions) records the upstream terms. Review the exact license texts and notices before redistributing Python packages or their native libraries. |
| Container images | A published image would distribute base layers, OS packages, installed dependencies, and copied migration scaffolding. Inventory the exact image, carry forward the Alembic notice, and review any source or relinking obligations before distribution. |
| Infrastructure tools | Terraform, the AWS provider, Kubernetes, Helm, kind, and the monitoring and queue images are separate build inputs. Review their terms if bundling or redistributing them. [HashiCorp Business Source License](https://www.hashicorp.com/en/bsl) |

Package metadata documents the installed examples. A separate inventory of platform-specific dependencies and container layers is needed for a binary release.
