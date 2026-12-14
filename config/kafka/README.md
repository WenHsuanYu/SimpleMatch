# Matching Kafka durability profile

`matching-production.properties` describes the current five-partition Matching journal
durability profile: replication factor 3, minimum ISR 2, delete-only cleanup, 30 calendar
days of retention, `acks=all` and idempotence. It replaces the older fifteen-partition
profile under ADR-0018. This is an executable configuration contract, **not** evidence
that a particular Local or production cluster has passed deployment certification.

The former single-broker RF1 Matching deployment profile has been retired. The RF1 Compose
and dependency-test fixtures maintain their own isolated broker configuration for integration
testing; they do not provision the Matching deployment journals through this profile.
The Local five-partition Kubernetes topology provisions its topics separately through
`deploy/k8s/kafka-kraft.yaml`. The shell profile cannot certify that deployment.

Use `scripts/provision-matching-topics.sh` to create the two topics and
`scripts/validate-matching-topic-profile.sh` to fail closed on profile drift. The production-shaped
Matching profile provisions only the final `matching.commands` and
`matching.events` streams. The retired `matching.executions` stream is not part of this topic
profile or any active deployment.

The validator requires effective broker configuration evidence for
`auto.create.topics.enable=false` and `unclean.leader.election.enable=false`.
The retired aggregate runner supplied a captured broker configuration file.
Current `verifyAll` does not rely on that historical report.
An explicitly authorized invocation of the validator must supply its
own immutable effective broker configuration evidence when a Kafka CLI cannot
query the static settings. A successful configuration check does not establish
five-owner end-to-end certification.
