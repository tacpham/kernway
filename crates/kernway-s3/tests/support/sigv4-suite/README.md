# AWS Signature Version 4 test suite

Vendored unchanged from AWS's signer, awslabs/aws-c-auth
(`tests/aws-signing-test-suite/v4`) at commit
f556deacd6e6d9dbf540ff00a9bf383688076874. Apache License 2.0, see `LICENSE`.

Each directory holds a request (`request.txt`), the signing context
(`context.json`), and the expected canonical request, string to sign,
signature and signed request, for signing in the `Authorization` header
(`header-*`) and in the query string (`query-*`). Run by
`crates/kernway-s3/tests/sigv4_suite.rs`.
