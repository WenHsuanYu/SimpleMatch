# Matching Kafka durability profile

`matching-production.properties` retains the older 15-partition production-shaped profile.
It specifies replication factor 3, minimum ISR 2, delete-only cleanup, and 30 calendar days
of retention. It also specifies `acks=all` and idempotence. ADR-0018 supersedes the
15-partition topology with a single five-owner target across environments. This file is
legacy source until the approved retirement is implemented; it is not current
five-owner certification evidence or external production certification.

The former single-broker RF1 Matching deployment profile has been retired. The RF1 Compose
and dependency-test fixtures maintain their own isolated broker configuration for integration
testing; they do not provision the Matching deployment journals through this profile.
The Local five-partition Kubernetes topology provisions its topics separately through
`deploy/k8s/kafka-kraft.yaml`. Do not assume the legacy shell profile validates that topology.

Use `scripts/provision-matching-topics.sh` to create the two topics and
`scripts/validate-matching-topic-profile.sh` to fail closed on profile drift. The production-shaped
Matching profile provisions only the final `matching.commands` and
`matching.events` streams. The retired `matching.executions` stream is not part of this topic
profile or any active deployment.

The retained validator requires effective broker configuration evidence for
`auto.create.topics.enable=false` and `unclean.leader.election.enable=false`.
The retired aggregate runner supplied a captured broker configuration file.
Current `verifyAll` no longer selects that legacy 15-partition report.
An explicitly authorized invocation of the legacy validator must supply its
own immutable effective broker configuration evidence when a Kafka CLI cannot
query the static settings. This is not five-owner certification.
