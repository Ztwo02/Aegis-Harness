# Security policy

## Scope

Security reports are welcome for the latest code on `main`. Relevant issues include incorrect approval binding, unexpected write authorization, duplicate business side effects after recovery, and unintended disclosure through tools, API responses, or traces.

## Report privately

Use GitHub's [private vulnerability reporting form](https://github.com/Ztwo02/Aegis-Harness/security/advisories/new). Keep sensitive details in the private report and use the public issue forms for ordinary bugs and feature requests.

Include the affected commit, the behavior you expected, the observed impact, and the smallest safe reproduction using synthetic or redacted data. Remove tokens, credentials, customer records, and private infrastructure details before sharing logs or traces.

Maintainers will use the private GitHub thread to request details and coordinate disclosure. The [advisories page](https://github.com/Ztwo02/Aegis-Harness/security/advisories) lists published advisories.

## Deployment boundary

The sample API is intended for local use. Before granting real write access, integrate authenticated approval and authorization, restrict tools to the business operation, and protect stored traces, checkpoints, and artifacts.
